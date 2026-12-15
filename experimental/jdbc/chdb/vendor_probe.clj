(ns jdbc.chdb.vendor-probe
  "Only loaded against the local DB proposal. No production driver changes."
  (:require [db.jdbc]
            [db.jdbc-shim :as shim]
            [jdbc.core :as jdbc]
            [jdbc.proto :as proto]
            [jdbc.chdb.engine :as engine]
            [jdbc.chdb.registry :as registry]
            [jdbc.chdb.capabilities :as caps]
            [jdbc.chdb-conformance :as t]
            [jdbc.chdb.durable.writer :as writer]
            [jdbc.chdb.durable.control :as control]
            [jdbc.chdb.durable.backend :as backend]
            [jdbc.chdb-durable-writer-test-support :as support]))

(defn- export! [h {:keys [sql format max-rows max-bytes] :as request}]
  (when-not (and (= #{:sql :format :max-rows :max-bytes} (set (keys request)))
                 (string? sql)
                 (contains? (:formats engine/query-bytes-capability) format)
                 (integer? max-rows) (<= 1 max-rows engine/max-encoded-result-rows)
                 (integer? max-bytes) (<= 1 max-bytes engine/max-encoded-result-bytes))
    (throw (ex-info "Invalid export" {:jdbc/sql-error true})))
  (engine/execute-query-bytes-handle h sql [] request))

(defn- insert! [h chunks]
  (engine/stream-insert-handle! h "insert into vendor_rows" chunks "JSONEachRow"))

(def request {:sql "select 42 n" :format :parquet :max-rows 2 :max-bytes 65536})

(defn- dispatch [c op arg]
  (shim/driver-operation (proto/connection c) :chdb op arg))

(defn- storage! []
  (let [calls (atom []) closes (atom 0)
        store (backend/memory-backend)
        acquired (control/acquire! store support/base-options)
        start (fn [_]
                (writer/start!
                 {:store store :token (:token acquired) :recovered-document (:head acquired)
                  :handle :model :database "default"
                  :engine-metadata {:version "26.7.3" :backup-format 1 :min-reader (:min-reader support/base-options)}
                  :operations (support/model-checkpoint-operations calls closes)}))
        unsupported (fn [& _] (throw (ex-info "Probe only" {:jdbc/sql-error true})))]
    (shim/register-driver!
     :model (assoc registry/registration
                   :uri-prefixes ["model:"] :vendor-names #{"model"}
                   :connect start :close writer/close! :valid? (constantly true)
                   :execute-any unsupported :update unsupported
                   :execute-batch unsupported :query-raw unsupported
                   :operations {:observe (fn [w _] (writer/persistence-observation w))
                                :checkpoint (fn [w _] (writer/checkpoint! w))}))
    (with-open [c (shim/connection "model:writer")]
      (let [observe #(shim/driver-operation c :model :observe nil)
            before (observe)]
        (t/check! :published :committed
                  (:status (shim/driver-operation c :model :checkpoint nil)))
        (let [head (control/read-head! store)
              effects @calls
              after (with-redefs [backend/get-bytes unsupported
                                  backend/get-with-etag unsupported
                                  backend/replace-if-match! unsupported]
                      (observe))]
          (t/check! :recovered :recovered (:confirmed-boundary before))
          (t/check! :changed :checkpoint (:confirmed-boundary after))
          (t/check! :stable after (observe))
          (t/check! :pure effects @calls)
          (t/check! :no-publication head (control/read-head! store)))))
    (t/check! :closed 1 @closes)))

(defn install! []
  (shim/register-driver! :chdb
                         (assoc registry/registration
                                :operations {:bytes export! :insert insert!
                                             :hold (fn [_ callback] (callback))})))

(defn query-bytes [c sql options]
  (dispatch c :bytes (assoc options :sql sql)))

(defn insert-rows! [c sql chunks]
  (when-not (= sql "insert into vendor_rows")
    (throw (ex-info "Only the fixture table is supported" {})))
  (dispatch c :insert chunks))

(defn -main [& _]
  (install!)
  (with-open [c (jdbc/connection t/uri)]
    (let [r (dispatch c :bytes request)]
      (t/check! :owned (:byte-count r) (alength (:bytes r)))
      (t/check! :parquet "PAR1" (String. (:bytes r) 0 4 "UTF-8")))
    (doseq [bad [(assoc request :max-rows 0) (assoc request :max-bytes 1)
                 (assoc request :sql "create table bad (n Int64) engine=Memory")]]
      (t/rejects! :limits #(dispatch c :bytes bad)))
    (jdbc/execute! c "create table vendor_rows (n Int64) engine=Memory")
    (dispatch c :insert ["{\"n\":1}\n" "{\"n\":2}\n"])
    (t/check! :rows [1 2] (mapv :n (jdbc/fetch c "select n from vendor_rows order by n")))
    (t/rejects! :cancel #(dispatch c :insert (lazy-seq (throw (ex-info "cancel" {})))))
    (t/check! :recover 7 (t/scalar c 7))
    (let [entered (promise) release (promise) started (promise)
          pending (future (dispatch c :hold (fn [] (deliver entered true) (deref release 5000 false))))]
      (try
        (t/check! :entered true (deref entered 2000 false))
        (let [closing (future (deliver started true) (.close c) :closed)]
          (t/check! :started true (deref started 2000 false))
          (t/check! :pending :waiting (deref closing 50 :waiting))
          (deliver release true)
          (t/check! :complete true (deref pending 2000 false))
          (t/check! :joined :closed (deref closing 2000 :timeout)))
        (finally (deliver release true)))))
  (caps/pool-case!
   (fn [old live]
     (t/rejects! :stale #(dispatch old :bytes request))
     (t/check! :valid true (pos? (:byte-count (dispatch live :bytes request))))))
  (with-open [c (jdbc/connection "sqlite::memory:")]
    (t/rejects! :wrong #(dispatch c :bytes request)))
  (storage!)
  (shutdown-agents)
  (println :vendor-operations :passed))
