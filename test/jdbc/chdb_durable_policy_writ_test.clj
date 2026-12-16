(ns jdbc.chdb-durable-policy-writ-test
  (:require [jdbc.chdb.durable-policy-writ :as adapter]
            [jdbc.chdb.durable-policy-writ-drift]
            [jdbc.chdb.durable-policy-writ-spec]
            [jdbc.chdb.durable.policy :as policy]
            [writ.hegel :as writ-hegel]
            [writ.spec :as writ]))

(def failures (atom 0))

(defn- check [label expected actual]
  (if (= expected actual)
    (println "  ok  " label)
    (do
      (swap! failures inc)
      (println "  FAIL" label "- expected" (pr-str expected)
               "got" (pr-str actual)))))

(def laws
  ['accepted-query-is-one-read-only-statement
   'accepted-execute-is-one-contained-plain-mutation
   'one-read-only-statement-is-accepted
   'one-contained-plain-mutation-is-accepted
   'secret-bearing-execute-is-rejected
   'cross-database-execute-is-rejected
   'database-lifecycle-execute-is-rejected
   'otherwise-valid-secret-execute-names-secrets
   'otherwise-valid-cross-database-execute-names-target
   'otherwise-valid-lifecycle-execute-names-lifecycle])

(def law-coverage
  (into {}
        (map (fn [law]
               [law {:min-hypothesis-true 1
                     :min-hypothesis-false 1
                     :min-conclusion-checks 1
                     ;; The accepted execute premise intentionally selects
                     ;; only one of the 120 bounded policy rows.
                     :max-discard-ratio 0.999}]))
        laws))

(defn- finite-analyses []
  (for [class [:ReadOnly :Mutating :MutatingGlobal :Control :Unknown]
        statement-count [[:Zero] [:One] [:Many 0]]
        secrets [false true]
        contained [false true]
        lifecycle [false true]]
    [:Analysis [class] statement-count secrets contained lifecycle]))

(defn- accepted? [operation analysis]
  (= [:Accepted] (adapter/authorize [operation] analysis)))

(defn- error-of [f]
  (try (f) nil (catch Throwable error error)))

(defn- check-independent-boundary! []
  (let [analyses (vec (finite-analyses))
        query-results (mapv #(accepted? :Query %) analyses)
        execute-results (mapv #(accepted? :Execute %) analyses)]
    ;; This table is intentionally independent of the Writ proposition. It is
    ;; retained as a deterministic oracle for the generated qualification.
    (check "the bounded descriptor domain has 120 analyses"
           120 (count analyses))
    (check "query accepts all eight irrelevant-flag variants of one read"
           8 (count (filter true? query-results)))
    (check "execute accepts exactly the contained plain mutation"
           1 (count (filter true? execute-results)))
    (check "an unmapped production reason fails the closed adapter"
           true
           (instance?
            IllegalArgumentException
            (with-redefs [policy/admission-reason (fn [_ _] :future)]
              (error-of #(adapter/authorize [:Query] (first analyses))))))))

(defn- check-plan! []
  (let [plan (writ/law-execution-plan
              'jdbc.chdb.durable-policy-writ-spec {:laws laws})
        types (:types plan)]
    (check "Writ exports law execution plan version 2"
           2 (:writ/law-execution-plan plan))
    (check "all binder-reachable application types are described"
           #{'Analysis 'QueryClass 'StatementCount}
           (set (keys types)))
    (check "Analysis retains its typed constructor fields"
           ['QueryClass 'StatementCount 'Bool 'Bool 'Bool]
           (get-in types ['Analysis :constructors 0 :fields]))
    (check "QueryClass retains all five constructors"
           #{:ReadOnly :Mutating :MutatingGlobal :Control :Unknown}
           (set (map :tag (get-in types ['QueryClass :constructors]))))))

(defn- check-generated-laws! []
  (let [report
        (writ-hegel/check-laws
         'jdbc.chdb.durable-policy-writ-spec
         {:laws laws
          :law-coverage law-coverage
          :run-options {:test-cases 10
                        :seed 20261220
                        :database ""
                        :verbosity :quiet
                        ;; Several useful policy laws deliberately have a
                        ;; narrow premise (the accepted execute row is 1/120
                        ;; of the bounded decision table). Non-vacuity is
                        ;; asserted separately from Hegel's generic filter
                        ;; health heuristic.
                        :suppress-health-checks [:filter-too-much]}})]
    (check "all original Writ policy laws pass generated qualification"
           true (:ok report))
    (check "the runner derives every law input from Writ descriptors"
           #{:derived}
           (set (map :source
                     (vals (get-in report
                                   [:provenance :input-generators :laws])))))
    (check "every implication exercises both premise outcomes"
           true
           (every?
            (fn [{:keys [law-coverage]}]
              (and (:passed? law-coverage)
                   (pos? (get-in law-coverage [:counts :hypothesis-true]))
                   (pos? (get-in law-coverage [:counts :hypothesis-false]))
                   (pos? (get-in law-coverage [:counts :conclusion-checks]))))
            (:runs report)))
    report))

(defn- failure-of [report]
  (let [result (get-in report [:runs 0 :result])]
    (or (first (:final result)) (first (:failures result)))))

(defn- check-planted-defect! []
  (let [report
        (writ-hegel/check-laws
         'jdbc.chdb.durable-policy-writ-spec
         {:target 'jdbc.chdb.durable-policy-writ-drift
          :laws ['secret-bearing-execute-is-rejected]
          :run-options {:test-cases 10
                        :seed 20261221
                        :database ""
                        :verbosity :quiet
                        :suppress-health-checks [:filter-too-much]}})
        confirmed (get-in report [:runs 0 :result :failures 0])
        failure (failure-of report)
        data (some-> failure :exception ex-data)
        minimized (get-in data [:input 'analysis])
        validation-plan
        (writ/law-execution-plan
         'jdbc.chdb.durable-policy-writ-spec
         {:target 'jdbc.chdb.durable-policy-writ-drift
          :laws ['secret-bearing-execute-is-rejected]})
        minimized-verdict
        ((-> validation-plan :laws first :evaluate!) [minimized])]
    (check "the original Writ law kills secret-bearing execute admission"
           false (:ok report))
    (check "the planted defect is attributed to the original law"
           'secret-bearing-execute-is-rejected (:writ/law data))
    (check "the minimized counterexample remains a typed Analysis value"
           :Analysis (first minimized))
    (check "the confirmed failure reproduced after shrinking"
           true (:reproduced? confirmed))
    (check "the minimized counterexample is still secret-bearing"
           true (nth minimized 3))
    (check "Writ accepts the minimized value and reproduces the law failure"
           :fail (:result minimized-verdict))))

(defn run-checks! []
  (reset! failures 0)
  (println "Durable policy Writ/Hegel qualification")
  (check-independent-boundary!)
  (check-plan!)
  (check-generated-laws!)
  (check-planted-defect!)
  (when-not (zero? @failures)
    (throw (ex-info (str @failures " Writ policy checks failed")
                    {:failures @failures})))
  (println "all Durable policy Writ/Hegel checks passed")
  true)

(defn -main [& _]
  (run-checks!))
