(ns jdbc.chdb-wal-landing
  "Fresh local or disposable loopback MinIO only. Reopen in another process."
  (:require [clojure.java.io :as io]
            [db.jdbc]
            [jdbc.core :as jdbc]
            [jdbc.chdb.durable :as durable]
            [jdbc.chdb.durable.backend :as backend]
            [jdbc.chdb.durable.control :as control]
            [jdbc.chdb.durable.local-posix :as local]
            [jdbc.chdb.durable.s3 :as s3]
            [jdbc.chdb.durable.s3-curl :as curl]
            [jdbc.chdb.durable.wal :as wal]))

(def batches 67)
(def width 128)
(def payload (str (.repeat "z" 510) "β雪😀/"))
(def auth {:access-key "MINIOACCESS" :secret-key "MINIOSECRET"})

(defn- storage [dir target create?]
  (if (= "local" target)
    (local/local-backend (.toPath (io/file dir "store")))
    (do
      (assert (re-matches #"http://127\.0\.0\.1:[0-9]+" target))
      (when create?
        (let [response (curl/request! {:method :put :url (str target "/wal-landing")
                                       :headers {} :request-body {:bytes (byte-array 0) :byte-count 0}
                                       :auth auth :region "us-east-1"
                                       :connect-timeout-ms 5000 :timeout-ms 30000})]
          (assert (= 200 (:status response)))))
      (backend/object-backend
       (s3/s3-backend (merge auth {:endpoint target :bucket "wal-landing" :prefix "codec"
                                   :region "us-east-1" :max-attempts 1
                                   :connect-timeout-ms 5000 :timeout-ms 30000}))
       "trial"))))

(defn- check-head [store i]
  (let [head (control/read-head! store)
        manifest (get-in head [:head "manifest"])]
    (assert (= [(inc i) true (mod i 16)]
               [(get manifest "seq") (some? (get manifest "base")) (count (get manifest "wal"))]))
    head))

(defn- confirmed! [receipt]
  (assert (#{:committed :reconciled} (:status receipt))))

(defn- insert [i]
  (let [text (StringBuilder.)]
    (.append text "INSERT INTO events FORMAT JSONEachRow\n")
    (dotimes [j width]
      (.append text (str "{\"n\":" (+ (* i width) j) ",\"v\":\"" payload "\"}\n")))
    (.toString text)))

(defn- write! [store]
  (assert (wal/native-prepared-enabled?))
  (with-open [c (jdbc/connection (durable/writer-dbspec
                                {:backend store :owner "wal-check" :instance "writer"
                                 :database "default" :lease-ttl-ms 120000
                                 :checkpoint-wal-reference-threshold 16}))]
    (jdbc/execute! c "CREATE TABLE events (n UInt64, v String) ENGINE=MergeTree ORDER BY n")
    (confirmed! (durable/checkpoint! c))
    (check-head store 0)
    (dotimes [i batches]
      (let [sql (insert i)
            t (System/nanoTime)
            receipt (durable/execute-and-flush! c sql)
            dt (- (System/nanoTime) t)]
        (confirmed! receipt)
        (check-head store (inc i))
        (println :publication (inc i) :ns dt))))
  (println :confirmed (* width batches)))

(defn- read! [store]
  (let [before (check-head store batches)
        n (* width batches)]
    (with-open [c (jdbc/connection (durable/snapshot-dbspec {:backend store}))]
      (assert (= {:total n :ids n :correct n}
                 (jdbc/fetch-one c
                   (str "SELECT count() total, uniqExact(n) ids, countIf(n < " n
                        " AND v = '" payload "') correct FROM events")))))
    (assert (= before (control/read-head! store)))
    (println :recovered n :head-unchanged true :native (wal/native-prepared-enabled?))))

(defn -main [mode dir target]
  (let [store (storage dir target (= mode "write"))]
    (case mode "write" (write! store) "read" (read! store))))
