(ns jdbc.chdb.durable.policy-core
  "Dependency-free Durable V1 admission decisions.")

(def ^:private query-classes
  #{:read-only :mutating :mutating-global :control :unknown})

(defn admission-reason
  "Return nil when `analysis` is admitted for `operation`, otherwise the
  stable rejection reason used by the throwing policy API.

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

    :else
    (cond
      (not= :mutating (:query-class analysis)) :query-class
      (not (:writes-only-target-database analysis)) :target-database
      (:changes-database-lifecycle analysis) :database-lifecycle
      (:has-secrets analysis) :secrets
      :else nil)))
