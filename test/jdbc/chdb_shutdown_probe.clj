(ns jdbc.chdb-shutdown-probe
  "Terminal process probe. Never run in a shared REPL or aggregate process."
  (:require [jdbc.chdb :as chdb]
            [jdbc.chdb.native :as native]
            [jolt.ffi :as ffi]))

(defn- expect! [stage expected actual]
  (when-not (= expected actual)
    (throw (ex-info "chDB shutdown contract failed"
                    {:stage stage :expected expected :actual actual}))))

(defn -main [expected-version]
  (native/ensure-loaded!)
  (expect! :version expected-version (native/chdb-version))
  (expect! :symbol true (boolean (ffi/find-symbol "chdb_shutdown")))
  (let [handle (native/open! ":memory:")]
    (try
      (expect! :query 1 (-> (chdb/execute-any handle "SELECT 1" []) :rows ffirst))
      (finally (native/close! handle))))
  (expect! :references 0 (:references (native/active-storage)))
  ;; An anchor alone is still a live connection. A rejection must leave the
  ;; host able to close it and retry. Only this process owns the engine.
  (let [shutdown-engine (ns-resolve 'jdbc.chdb.native 'chdb-shutdown)
        hook (ns-resolve 'jdbc.chdb.native 'close-anchor-at-process-exit!)]
    (expect! :anchored 1 (shutdown-engine))
    (hook)
    (expect! :closed :exit-closed (:phase (native/active-storage)))
    ;; Legacy hooks only close the anchor. Probe their optional stop here.
    (when (#{"26.7.3" "26.9.0"} expected-version)
      (expect! :legacy-stop 0 (shutdown-engine)))
    (hook)
    (expect! :repeat 0 (shutdown-engine)))
  (expect! :reopen :jdbc.chdb.native/process-exiting
           (try (native/open! ":memory:") nil
                (catch Throwable e (:type (ex-data e)))))
  (println "PASS terminal chdb_shutdown" expected-version))
