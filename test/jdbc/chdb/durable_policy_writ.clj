(ns jdbc.chdb.durable-policy-writ
  "Small tagged-data facade used by the Writ specification.

  The production policy deliberately accepts ordinary maps and throws
  ExceptionInfo on rejection.  This facade changes neither contract: it only
  gives Writ a closed input and result vocabulary while continuing to invoke
  the real policy functions."
  (:require [jdbc.chdb.durable.policy :as policy]))

(def ^:private query-classes
  {:ReadOnly :read-only
   :Mutating :mutating
   :MutatingGlobal :mutating-global
   :Control :control
   :Unknown :unknown})

(defn- rejection-reason [reason]
  ;; Keep this projection closed: a new production reason must update the
  ;; Writ vocabulary instead of becoming a type-correct nil constructor.
  (case reason
    :invalid-analysis :InvalidAnalysis
    :statement-count :WrongStatementCount
    :query-class :QueryClassRejected
    :target-database :TargetDatabase
    :database-lifecycle :DatabaseLifecycle
    :secrets :Secrets))

(defn- statement-count [[tag value]]
  (case tag
    :Zero 0
    :One 1
    :Many (+ 2 value)))

(defn analysis-map
  "Translate one valid Writ Analysis value to the production policy map."
  [[_ query-class count-value has-secrets
    writes-only-target-database changes-database-lifecycle]]
  {:query-class (get query-classes (first query-class))
   :statement-count (statement-count count-value)
   :has-secrets has-secrets
   :writes-only-target-database writes-only-target-database
   :changes-database-lifecycle changes-database-lifecycle})

(defn authorize
  "Run the real Durable policy and project its result to Writ Decision."
  [operation analysis]
  (let [reason (policy/admission-reason
                (case (first operation) :Query :query :Execute :execute)
                (analysis-map analysis))]
    (if reason
      [:Rejected [(rejection-reason reason)]]
      [:Accepted])))
