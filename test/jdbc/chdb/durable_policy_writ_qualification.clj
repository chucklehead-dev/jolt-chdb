(ns jdbc.chdb.durable-policy-writ-qualification
  "Backend-neutral qualification of the Durable policy Writ laws."
  (:require [clojure.edn :as edn]
            [jdbc.chdb.durable-policy-writ :as adapter]
            [jdbc.chdb.durable-policy-writ-drift]
            [jdbc.chdb.durable-policy-writ-spec]
            [jdbc.chdb.durable.policy-core :as policy-core]
            [writ.generated :as generated]
            [writ.spec :as writ]))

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
                     :max-discard-ratio 0.999}]))
        laws))

(defn- require! [label condition evidence]
  (when-not condition
    (throw (ex-info (str "Durable policy Writ qualification failed: "
                         (name label))
                    {:label label :evidence evidence}))))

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
    (require! :bounded-domain (= 120 (count analyses)) {:count (count analyses)})
    (require! :query-boundary (= 8 (count (filter true? query-results)))
              {:accepted (count (filter true? query-results))})
    (require! :execute-boundary (= 1 (count (filter true? execute-results)))
              {:accepted (count (filter true? execute-results))})
    (require!
     :closed-reason-projection
     (instance?
      IllegalArgumentException
      (with-redefs [policy-core/admission-reason (fn [_ _] :future)]
        (error-of #(adapter/authorize [:Query] (first analyses)))))
     {})))

(defn- check-plan! []
  (let [plan (writ/law-execution-plan
              'jdbc.chdb.durable-policy-writ-spec {:laws laws})
        types (:types plan)]
    (require! :plan-version (= 2 (:writ/law-execution-plan plan)) plan)
    (require! :reachable-types
              (= #{'Analysis 'QueryClass 'StatementCount} (set (keys types)))
              {:types (keys types)})
    (require! :analysis-fields
              (= ['QueryClass 'StatementCount 'Bool 'Bool 'Bool]
                 (get-in types ['Analysis :constructors 0 :fields]))
              {:analysis (get types 'Analysis)})
    (require! :query-classes
              (= #{:ReadOnly :Mutating :MutatingGlobal :Control :Unknown}
                 (set (map :tag
                           (get-in types ['QueryClass :constructors]))))
              {:query-class (get types 'QueryClass)})))

(defn- run-options [backend seed]
  (cond-> {:test-cases (if (= :hegel backend) 10 500)
           :seed seed}
    (= :hegel backend)
    (assoc :database ""
           :verbosity :quiet
           :suppress-health-checks [:filter-too-much])))

(defn- generated-run [backend target selected-laws coverage seed]
  (generated/check-laws
   'jdbc.chdb.durable-policy-writ-spec
   (cond-> {:backend backend
            :target target
            :laws selected-laws
            :domains {:from :writ}
            :run-options (select-keys (run-options backend seed)
                                      [:test-cases :seed])}
     coverage (assoc :law-coverage coverage)
     (= :hegel backend)
     (assoc :backend-options
            (dissoc (run-options backend seed) :test-cases :seed)))))

(defn- non-vacuous? [run]
  (let [coverage (:law-coverage run)]
    (and (true? (:passed? coverage))
         (pos? (get-in coverage [:counts :hypothesis-true]))
         (pos? (get-in coverage [:counts :hypothesis-false]))
         (pos? (get-in coverage [:counts :conclusion-checks])))))

(defn- derived-domain? [domain]
  (and (= :bindings (:shape domain))
       (= :writ (:source domain))
       (= [{:binding 'analysis :declared-type 'Analysis}]
          (:bindings domain))))

(defn- minimized-verdict [analysis]
  (let [plan (writ/law-execution-plan
              'jdbc.chdb.durable-policy-writ-spec
              {:target 'jdbc.chdb.durable-policy-writ-drift
               :laws ['secret-bearing-execute-is-rejected]})]
    ((-> plan :laws first :evaluate!) [analysis])))

(defn- semantic-summary [backend good bad]
  (let [bad-run (get-in bad [:runs 0])
        failure (:failure bad-run)
        analysis (get-in failure [:input 'analysis])
        good-laws (set (map :law (:runs good)))
        domains (get-in good [:provenance :domains])]
    {:good-pass? (true? (:ok good))
     :all-derived?
     (and (= (set laws) (set (keys domains)))
          (every? derived-domain? (vals domains)))
     :all-non-vacuous?
     (and (= (set laws) good-laws)
          (every? non-vacuous? (:runs good)))
     :bad-detected? (false? (:ok bad))
     :bad-law (= 'secret-bearing-execute-is-rejected (:law bad-run))
     :bad-domain-valid? (true? (get-in failure [:domain :valid?]))
     :bad-analysis-typed? (= :Analysis (first analysis))
     :bad-secret-retained? (true? (nth analysis 3 nil))
     :bad-law-still-fails? (= :fail (:result (minimized-verdict analysis)))
     :bad-confirmed?
     (case backend
       :hegel (true? (:reproduced? failure))
       :test-check (= :fail (get-in failure [:writ-verdict :result]))
       false)}))

(def expected-summary
  {:good-pass? true
   :all-derived? true
   :all-non-vacuous? true
   :bad-detected? true
   :bad-law true
   :bad-domain-valid? true
   :bad-analysis-typed? true
   :bad-secret-retained? true
   :bad-law-still-fails? true
   :bad-confirmed? true})

(defn qualify! [backend]
  (require! :backend (contains? #{:test-check :hegel} backend)
            {:backend backend})
  (check-independent-boundary!)
  (check-plan!)
  (let [good (generated-run backend
                            'jdbc.chdb.durable-policy-writ
                            laws law-coverage 20261220)
        bad (generated-run backend
                           'jdbc.chdb.durable-policy-writ-drift
                           ['secret-bearing-execute-is-rejected]
                           nil 20261221)
        summary (semantic-summary backend good bad)]
    (require! :semantic-summary (= expected-summary summary)
              {:backend backend :summary summary :good good :bad bad})
    {:backend backend :summary summary}))

(defn compare! [test-check-path hegel-path]
  (let [test-check (edn/read-string (slurp test-check-path))
        hegel (edn/read-string (slurp hegel-path))]
    (require! :test-check-report (= :test-check (:backend test-check))
              {:report test-check})
    (require! :hegel-report (= :hegel (:backend hegel)) {:report hegel})
    (require! :backend-parity (= (:summary test-check) (:summary hegel))
              {:test-check test-check :hegel hegel})
    true))
