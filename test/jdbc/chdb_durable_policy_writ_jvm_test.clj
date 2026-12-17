(ns jdbc.chdb-durable-policy-writ-jvm-test
  (:require [jdbc.chdb.durable-policy-writ-qualification :as qualification]))

(defn -main [& [mode first-path second-path]]
  (if (= "compare" mode)
    (do
      (qualification/compare! first-path second-path)
      (println "Durable policy generated backends agree semantically"))
    (let [report (qualification/qualify! :test-check)]
      (when mode (spit mode (pr-str report)))
      (println "Durable policy Writ/test.check qualification passed")))
  (shutdown-agents))
