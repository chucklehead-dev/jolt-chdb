(ns jdbc.chdb.upstream-runner
  (:require [jdbc.chdb.registry :as registry]
            [jdbc.chdb.capabilities :as caps]
            [jdbc.chdb-conformance :as suite]))

(defn -main [& [mode]]
  (suite/ordinary! registry/typed-param)
  (caps/verify! (= "prototype" mode)))
