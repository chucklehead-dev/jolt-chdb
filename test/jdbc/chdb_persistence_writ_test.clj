(ns jdbc.chdb-persistence-writ-test
  (:require [clojure.string :as str]
            [hegel.generator :as g]
            [jdbc.chdb.persistence-writ :as workflow]
            [jdbc.chdb.persistence-writ-spec]
            [writ.hegel :as writ-hegel]))

(def failures (atom 0))

(defn- check [label expected actual]
  (if (= expected actual)
    (println "  ok  " label)
    (do
      (swap! failures inc)
      (println "  FAIL" label "- expected" (pr-str expected)
               "got" (pr-str actual)))))

(def input-generator
  (g/hmap {:value (g/integer -1000000 1000000)
           :label (g/string {:max-size 32
                             :alphabet "abcXYZ09 _-λ😀"})}))

(def run-options
  {:test-cases 16
   :seed 20261222
   :database ""
   :verbosity :quiet})

(defn- qualification [drift?]
  (workflow/reset-fixture-counts!)
  (let [report
        (writ-hegel/check-behavior
         'jdbc.chdb.persistence-writ-spec
         {:input-generator input-generator
          :setup #(workflow/fixture drift?)
          :execute (partial workflow/trace! 'jdbc.chdb.persistence-writ)
          :teardown workflow/teardown!
          :run-options (cond-> run-options
                         (not drift?) (assoc :phases [:generate]))})]
    [report @workflow/fixtures-opened @workflow/fixtures-torn-down]))

(defn- retained-failure [report]
  (or (first (get-in report [:result :final]))
      (first (get-in report [:result :failures]))))

(defn- failure-summary [report]
  (when-let [error (some-> report retained-failure :exception)]
    {:class (str (class error))
     :message (ex-message error)
     :data (ex-data error)
     :suppressed (mapv (fn [suppressed]
                         {:class (str (class suppressed))
                          :message (ex-message suppressed)
                          :data (ex-data suppressed)})
                       (.getSuppressed ^Throwable error))}))

(defn run-checks! []
  (reset! failures 0)
  (println "chDB persistence Writ/Hegel qualification")
  (let [[good opened closed]
        (qualification false)]
    (when-not (:ok good)
      (println "  diagnostic" (pr-str (failure-summary good))))
    (check "real create/insert/close/reopen/read behavior conforms"
           true (:ok good))
    (check "the caller's bounded persistence generator is disclosed"
           :caller (get-in good [:provenance :input-generator :source]))
    (check "every generated fixture completed teardown"
           [true opened] [(pos? opened) closed]))
  (let [[bad opened closed]
        (qualification true)
        failure (retained-failure bad)
        data (some-> failure :exception ex-data)
        minimized (get-in data [:writ/verdict :report :run :in])
        errors (get-in data [:writ/verdict :report :errors])]
    (when-not (= "hegel.writ/behaviour-mismatch" (:hegel/origin data))
      (println "  control diagnostic" (pr-str (failure-summary bad))))
    (check "the stale read projection fails the original Writ value law"
           false (:ok bad))
    (check "the failure has the stable Writ behavior identity"
           "hegel.writ/behaviour-mismatch" (:hegel/origin data))
    (check "the minimized counterexample remains an exact input map"
           #{:value :label} (set (keys minimized)))
    (check "the retained Writ report names the value-law failure"
           true (boolean (some #(str/includes? % "drop-table") errors)))
    (check "the planted failure reproduces after shrinking"
           true (boolean (:reproduced? (first (get-in bad
                                                       [:result :failures])))))
    (check "failure and shrink replay complete every teardown"
           [true opened] [(pos? opened) closed]))
  (when-not (zero? @failures)
    (throw (ex-info (str @failures " persistence Writ checks failed")
                    {:failures @failures})))
  (println "all chDB persistence Writ/Hegel checks passed")
  true)

(defn -main [& _]
  (try
    (run-checks!)
    (finally
      (shutdown-agents))))
