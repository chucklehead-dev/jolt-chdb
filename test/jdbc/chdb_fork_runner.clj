(ns jdbc.chdb-fork-runner
  (:require [db.jdbc]
            [jdbc.chdb :as chdb]
            [jdbc.chdb-conformance :as suite]))

(defn -main [& _]
  (suite/ordinary! chdb/typed-param))
