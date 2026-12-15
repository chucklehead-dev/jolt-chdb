(ns jdbc.chdb.upstream-runner
  (:require [jdbc.chdb.registry :as registry]
            [jdbc.chdb.capabilities :as caps]
            [jdbc.chdb-registry-swarm :as swarm]
            [jdbc.chdb-conformance :as suite]))

(defn -main [& [mode]]
  (suite/ordinary! registry/typed-param)
  (caps/verify! (= "prototype" mode))
  (suite/batch-reuse! :upstream)
  (suite/mutation-controls!)
  (swarm/exercise!)
  (swarm/property! "leases" false caps/leases!)
  (println :registry-suite :upstream :passed))
