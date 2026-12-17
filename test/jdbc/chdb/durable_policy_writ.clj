(ns jdbc.chdb.durable-policy-writ
  "Tagged-data facade for the portable Durable policy decision."
  (:require [jdbc.chdb.durable-policy-writ-data :as data]
            [jdbc.chdb.durable.policy-core :as policy-core]))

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

(defn authorize
  "Run the Durable decision core and project its result to Writ Decision."
  [operation analysis]
  (let [reason (policy-core/admission-reason
                (case (first operation) :Query :query :Execute :execute)
                (data/analysis-map analysis))]
    (if reason
      [:Rejected [(rejection-reason reason)]]
      [:Accepted])))
