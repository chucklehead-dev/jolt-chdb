(ns jdbc.chdb-durable-policy-writ-test
  (:require [jdbc.chdb.durable-policy-writ-qualification :as qualification]))

(defn -main [& [output-path]]
  (let [report (qualification/qualify! :hegel)]
    (when output-path (spit output-path (pr-str report)))
    (println "Durable policy Writ/Hegel qualification passed")))
