(ns jdbc.chdb-fork-runner
  (:require [db.jdbc]
            [jdbc.chdb :as chdb]
            [jdbc.chdb-registry-swarm :as swarm]
            [jdbc.chdb-conformance :as suite]))

(defn -main [& [mode]]
  (suite/ordinary! chdb/typed-param)
  (suite/batch-reuse! (if (= mode "fixed") :fixed-fork :fork))
  (suite/mutation-controls!)
  (swarm/exercise!)
  (when (= mode "fixed") (swarm/batch-properties!))
  (println :registry-suite :fork :passed))
