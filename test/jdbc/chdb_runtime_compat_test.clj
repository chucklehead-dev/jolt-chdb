(ns jdbc.chdb-runtime-compat-test
  "Stock-runtime driver gate, including Hegel properties and lifecycle swarms.
  Optional compiler-fork JSON backends retain their separate qualification."
  (:require [jdbc.chdb-property-test :as properties]
            [jdbc.chdb.native :as native]))

(defn -main [& _]
  (properties/run-properties!)
  (println "Native chDB version:" (native/chdb-version))
  (println "Stock runtime driver properties and lifecycle swarm passed")
  (shutdown-agents)
  (System/exit 0))
