(ns jdbc.chdb
  "Explicit chDB driver registration and high-level chDB extension APIs."
  (:require [db.driver :as driver]
            [db.export :as export]
            [db.jdbc-shim :as shim]
            [jdbc.chdb.engine :as engine]
            [jdbc.chdb.native :as native]
            [jdbc.proto :as proto]))

(defrecord TypedParam [type value]
  engine/ExplicitParameter
  (parameter-pair [_] [type value]))

(defn typed-param
  "Supply an explicit ClickHouse type, primarily for nullable nil parameters."
  [type value]
  (let [[t v] (engine/checked-parameter type value)]
    (->TypedParam t v)))

(def max-encoded-result-rows engine/max-encoded-result-rows)
(def max-encoded-result-bytes engine/max-encoded-result-bytes)
(def default-encoded-result-rows engine/default-encoded-result-rows)
(def default-encoded-result-bytes engine/default-encoded-result-bytes)
(def with-query-statistics engine/with-query-statistics)
(def query-bytes-capability engine/query-bytes-capability)
(def prepare-query engine/prepare-query)
(def prepared-sql engine/prepared-sql)
(def classification-sql engine/classification-sql)
(def execute-owned-any-with-query-buffer engine/execute-owned-any-with-query-buffer)
(def execute-owned-compact-json-stream-with-query-buffer engine/execute-owned-compact-json-stream-with-query-buffer)
(def execute-owned-stream-or-query-with-query-buffer engine/execute-owned-stream-or-query-with-query-buffer)
(def execute-prepared-any engine/execute-prepared-any)
(def execute-prepared-any-with-query-buffer engine/execute-prepared-any-with-query-buffer)
(def execute-any-with-query-buffer engine/execute-any-with-query-buffer)
(def execute-any engine/execute-any)
(def json-rows-insert-prefix engine/json-rows-insert-prefix)
(def execute-query-bytes-handle engine/execute-query-bytes-handle)

(defn insert-json-rows!
  "Insert an encoder-produced JSONEachRow String through an ordinary chDB
  connection. Identifiers are validated and quoted by
  `json-rows-insert-prefix`; payload bytes are never scanned for placeholders.

  Payload is trusted format-encoded row data, not arbitrary SQL. Identifier
  validation does not validate JSON, row shape, numeric values or payload size;
  the encoder/caller owns those checks and libchdb owns format parsing. This
  API does not promise safe execution of adversarial unvalidated payloads.
  Durable connections are rejected: their exact SQL preparation, policy and
  WAL admission must continue through their ordinary JDBC execution path.
  Native execution retains the existing handle lock and result ownership."
  [conn table columns payload]
  (let [prepared (engine/prepare-json-rows table columns payload)
        {:keys [handle]} (shim/driver-context (proto/connection conn) :chdb)]
    (execute-prepared-any handle prepared)))

(defn query-bytes
  "Execute one result-bounded SELECT and return an owned Arrow or Parquet byte
  array. SQL is trusted application input; result caps do not bound arbitrary
  SELECT execution cost or table-function access.

  `query` is a SQL string or `[sql & params]`, matching jdbc.core/HoneySQL SQL
  vectors. Options requires `:format` (`:arrow` or `:parquet`); `:max-rows` and
  `:max-bytes` may lower, but never exceed, the public hard caps. The native
  result and its buffer are destroyed before this function returns. No output
  path is accepted: filesystem and HTTP download policy belongs to the caller."
  [conn query options]
  (export/query-bytes conn query options))

(def chdb-driver
  (reify driver/Driver
    (descriptor [_]
      {:id :chdb
       :aliases #{"chdb"}
       :uri-prefixes ["chdb:"]
       :product-name "ClickHouse (chDB)"
       :capabilities {:transactions :none :generated-keys :none
                      :query-bytes query-bytes-capability}
       :constraints {:active-storage-paths :one-per-process-lifetime
                     :logical-databases {:spec-key :database
                                         :create-if-missing true
                                         :identifier :ascii-simple}}
       :schema-sql nil})
    (open-handle [_ spec] (engine/open-spec! spec))
    (close-handle [_ handle] (native/close! handle))
    (execute-handle [_ handle sql params] (execute-any handle sql params))

    export/QueryBytesDriver
    (query-bytes-handle [_ handle sql params options]
      (execute-query-bytes-handle handle sql params options))))

(driver/register! chdb-driver)

(defn stream-insert!
  "Insert bounded format-encoded chunks. The native stream never escapes this
  call; it is finalized or canceled and destroyed on every path."
  ([conn query chunks] (stream-insert! conn query chunks {:format "JSONEachRow"}))
  ([conn query chunks {:keys [format] :or {format "JSONEachRow"}}]
   (let [shim-conn (proto/connection conn)
         {:keys [handle]} (shim/driver-context shim-conn :chdb)]
     (engine/stream-insert-handle! handle query chunks format))))
