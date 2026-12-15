(ns jdbc.chdb-registry-bench
  (:require [db.jdbc]
            [jolt.host :as host]
            [jdbc.chdb.native :as native]
            [jdbc.core :as jdbc]
            [jdbc.proto :as proto]
            [next.jdbc :as next]))

(def uri "chdb::memory:")

(defn allocated [] (+ (host/bytes-allocated) (host/gc-bytes)))

(defn measure [id n f]
  (dotimes [_ 5] (f))
  (let [refs (:references (native/active-storage))
        start-bytes (allocated)
        samples (vec (repeatedly n (fn [] (let [start (System/nanoTime)]
                                            (f)
                                            (- (System/nanoTime) start)))))]
    (println "ALLOC" id (quot (- (allocated) start-bytes) n))
    (assert (= refs (:references (native/active-storage))))
    (println "SAMPLE" id (pr-str samples))))

(defn reader []
  (with-open [c (jdbc/connection uri)]
    (dotimes [_ 10] (jdbc/fetch c "select number n from numbers(100)"))))

(defn -main [& [provider]]
  (require (if (= provider "up") 'jdbc.chdb.registry 'jdbc.chdb))
  (measure "open" 40 #(with-open [c (jdbc/connection uri)] nil))
  (with-open [c (jdbc/connection uri)]
    (with-open [s (.prepareStatement (proto/connection c) "select ? n")]
      (measure "prepared" 100 #(do (.setObject s 1 27)
                                  (with-open [r (.executeQuery s)]
                                    (.next r)
                                    (assert (= 27 (.getObject r 1)))))))
    (doseq [n [10 10000]]
      (let [sql (str "select number n from numbers(" n ")")]
        (measure (str "rows-" n) 20 #(assert (= n (count (jdbc/fetch c sql)))))))
    (measure "early" 20 #(assert (= 0 (reduce (fn [_ row] (reduced (:n row))) nil
                                             (next/plan c ["select number n from numbers(10000)"])))))
    (jdbc/execute! c "create table samples (n Int64) engine=Memory")
    ;; A fresh statement avoids replaying previously submitted groups on cb06349c.
    (measure "batch" 20
             #(with-open [s (.prepareStatement (proto/connection c) "insert into samples values (?)")]
                (dotimes [i 10] (.setObject s 1 i) (.addBatch s))
                (assert (= 10 (count (.executeBatch s))))))
    (assert (= 250 (:n (jdbc/fetch-one c "select count() n from samples"))))
    (measure "parallel" 10 #(let [a (future (reader)) b (future (reader))] @a @b)))
  (shutdown-agents))
