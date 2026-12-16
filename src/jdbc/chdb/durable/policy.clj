(ns jdbc.chdb.durable.policy
  "Fail-closed Durable V1 admission policy over chdb-core query analysis."
  (:require [jdbc.chdb.native :as native]))

(def ^:private query-classes
  #{:read-only :mutating :mutating-global :control :unknown})

(defn- reject! [operation reason analysis]
  (throw (ex-info "SQL is not admissible for this Durable operation"
                  {:type ::rejected
                   :operation operation
                   :reason reason
                   :analysis analysis})))

(defn admission-reason
  "Return nil when `analysis` is admitted for `operation`, otherwise the
  stable rejection reason used by the throwing policy API.

  This pure decision boundary is intentionally data-only. It lets consumers
  qualify the complete admission table without translating thrown exceptions,
  while `authorize-query!` and `authorize-execute!` remain the public gates.
  `operation` is exactly `:query` or `:execute`; any other value returns
  `:invalid-analysis`."
  [operation analysis]
  (cond
    (not (contains? #{:query :execute} operation))
    :invalid-analysis

    (not (and (map? analysis)
              (contains? query-classes (:query-class analysis))
              (integer? (:statement-count analysis))
              (not (neg? (:statement-count analysis)))
              (boolean? (:has-secrets analysis))
              (boolean? (:writes-only-target-database analysis))
              (boolean? (:changes-database-lifecycle analysis))))
    :invalid-analysis

    (not= 1 (:statement-count analysis))
    :statement-count

    (= :query operation)
    (when-not (= :read-only (:query-class analysis)) :query-class)

    (= :execute operation)
    (cond
      (not= :mutating (:query-class analysis)) :query-class
      (not (:writes-only-target-database analysis)) :target-database
      (:changes-database-lifecycle analysis) :database-lifecycle
      (:has-secrets analysis) :secrets
      :else nil)

    :else nil))

(defn authorize-query!
  "Accept only one read-only statement. Secret-bearing reads are admissible
  because query text is not written to the statement WAL; telemetry/logging
  layers remain responsible for redaction."
  [analysis]
  (when-let [reason (admission-reason :query analysis)]
    (reject! :query reason analysis))
  analysis)

(defn call-with-query-error-redaction
  "Run one already-authorized read. Successful return values are passed
  through unchanged. When query analysis marks the SQL as secret-bearing,
  replace only a thrown engine diagnostic with a fixed public SQL error that
  retains neither the original message, data, nor cause. Non-secret failures
  retain their exact throwable identity."
  [analysis f]
  (try
    (f)
    (catch Throwable error
      (if (true? (:has-secrets analysis))
        (throw (ex-info "Secret-bearing Durable query failed"
                        {:type ::secret-query-failed
                         :jdbc/sql-error true}))
        (throw error)))))

(defn authorize-execute!
  "Accept exactly one persistent mutation wholly contained in the managed
  database, with no database-lifecycle change and no secret-bearing text."
  [analysis]
  (when-let [reason (admission-reason :execute analysis)]
    (reject! :execute reason analysis))
  analysis)

(defn analyze-query!
  "Classify SQL through chdb-core and apply the Durable query gate."
  [handle sql target-database]
  (authorize-query! (native/classify-query! handle sql target-database)))

(defn analyze-execute!
  "Classify SQL through chdb-core and apply the Durable execute/WAL gate."
  [handle sql target-database]
  (authorize-execute! (native/classify-query! handle sql target-database)))
