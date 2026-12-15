(ns jdbc.chdb-fork-runner
  (:require [db.jdbc]
            [jdbc.chdb :as chdb]
            [jdbc.chdb-registry-swarm :as swarm]
            [jdbc.chdb-conformance :as suite]))

(defn -main [& _]
  (suite/ordinary! chdb/typed-param)
  (suite/batch-reuse! :fork)
  (suite/mutation-controls!)
  (swarm/exercise!)
  (swarm/batch-properties!)
  (println :registry-suite :fork :passed))
