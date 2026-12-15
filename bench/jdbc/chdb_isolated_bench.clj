(ns jdbc.chdb-isolated-bench
  (:require [jdbc.chdb-registry-bench :as bench]
            [jdbc.chdb-batch-profile :as batch]
            [jdbc.chdb.engine :as engine]
            [jdbc.core :as jdbc]
            [jdbc.proto :as proto]
            [clojure.string :as str]))

(defn observe! [label n f]
  ;; Collect engine timings separately so observation does not affect samples.
  (bench/measure label n f)
  (let [samples (vec (repeatedly 25
                                 #(let [qs (:queries (engine/with-query-statistics f))]
                                    (assert (= (if (= label "batch") 10 1) (count qs)))
                                    (long (* 1e9 (reduce + (map :elapsed-seconds qs)))))))]
    (println "SAMPLE" (str label "-engine") (pr-str samples))))

(defn -main [& [provider workload]]
  (require (if (= provider "up") 'jdbc.chdb.registry 'jdbc.chdb))
  (with-open [c (jdbc/connection bench/uri)]
    (let [raw (proto/connection c)]
      (case workload
        "read" (observe! workload 150 #(assert (= 10 (count (jdbc/fetch c "select number n from numbers(10)")))))
        "prepared" (with-open [s (.prepareStatement raw "select ? n")]
                     (observe! workload 150
                               #(do (.setObject s 1 27)
                                    (with-open [r (.executeQuery s)]
                                      (assert (.next r))
                                      (assert (= 27 (.getObject r 1)))))))
        ("batch" "multi")
        (let [bulk (str "insert into samples values " (str/join "," (repeat 10 "(?)")))]
          (jdbc/execute! c "create table samples (n Int64) engine=Memory")
          (if (= workload "batch")
            (observe! workload 60 #(with-open [s (.prepareStatement raw "insert into samples values (?)")]
                                     (batch/submit! s)))
            (with-open [s (.prepareStatement raw bulk)]
              (observe! workload 60 #(do (dotimes [i 10] (.setObject s (inc i) i))
                                         (.executeUpdate s)))))
          ;; Five warm-ups, 60 timed and 25 separately instrumented submissions.
          (assert (= {:total 900 :s 4050}
                     (jdbc/fetch-one c "select count() total, sum(n) s from samples")))))))
  (shutdown-agents))
