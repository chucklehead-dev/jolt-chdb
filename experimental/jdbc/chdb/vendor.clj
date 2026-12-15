(ns jdbc.chdb.vendor
  "Prototype-only operations for the fixed native comparison workload."
  (:require [db.jdbc-shim :as shim]
            [jdbc.proto :as proto]
            [jdbc.chdb.engine :as engine]
            [jdbc.chdb.registry :as registry]))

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

(defn install! []
  (shim/register-driver! :chdb
                         (assoc registry/registration
                                :operations {:bytes export! :insert insert!})))

(defn- dispatch [c op arg]
  (shim/driver-operation (proto/connection c) :chdb op arg))

(defn query-bytes [c sql options]
  (dispatch c :bytes (assoc options :sql sql)))

(defn insert-rows! [c sql chunks]
  (when-not (= sql "insert into vendor_rows")
    (throw (ex-info "Only the fixture table is supported" {})))
  (dispatch c :insert chunks))
