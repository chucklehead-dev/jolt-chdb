(ns jdbc.chdb.durable-policy-writ-drift
  "Pure planted defect used to qualify the Writ/Hegel consumer seam."
  (:require [jdbc.chdb.durable-policy-writ :as correct]
            [jdbc.chdb.durable.policy :as policy]))

(def ^:private rejection-reasons
  {:invalid-analysis :InvalidAnalysis
   :statement-count :WrongStatementCount
   :query-class :QueryClassRejected
   :target-database :TargetDatabase
   :database-lifecycle :DatabaseLifecycle
   :secrets :Secrets})

(defn authorize [operation analysis]
  ;; Model the security regression directly: a secret-bearing execute is
  ;; admitted. Every other decision still comes from the real policy core.
  (let [execute? (= [:Execute] operation)
        analysis-map (correct/analysis-map analysis)
        reason (policy/admission-reason
                (if execute? :execute :query)
                analysis-map)]
    (if (or (and execute? (:has-secrets analysis-map)) (nil? reason))
      [:Accepted]
      [:Rejected [(get rejection-reasons reason :InvalidAnalysis)]])))
