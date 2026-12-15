(ns jdbc.chdb-batch-profile
  (:require [jdbc.chdb-registry-bench :as bench]
            [jdbc.core :as jdbc]
            [jdbc.proto :as proto]
            [clojure.string :as str]))

(defn submit! [s]
  (dotimes [i 10] (.setObject s 1 i) (.addBatch s))
  (assert (= 10 (count (.executeBatch s)))))

(defn -main [& [provider order]]
  (require (if (= provider "up") 'jdbc.chdb.registry 'jdbc.chdb))
  (with-open [c (jdbc/connection bench/uri)]
    (let [raw (proto/connection c)
          sql "insert into samples values (?)"
          bulk (str "insert into samples values " (str/join "," (repeat 10 "(?)")))
          verify (fn [n] (assert (= {:total n :s (quot (* n 45) 10)}
                                    (jdbc/fetch-one c "select count() total, sum(n) s from samples"))))]
      (jdbc/execute! c "create table samples (n Int64) engine=Memory")
      (let [writes (atom 0)
            workloads [:fresh :reuse :multi :read :parallel]]
        (doseq [id (if (= order "reverse") (reverse workloads) workloads)]
          (case id
            :fresh (bench/measure "fresh" 40 #(with-open [s (.prepareStatement raw sql)] (submit! s)))
            :reuse (with-open [s (.prepareStatement raw sql)]
                     (bench/measure "reuse" 40 #(submit! s)))
            :multi (with-open [s (.prepareStatement raw bulk)]
                     (bench/measure "multi" 40 #(do (dotimes [i 10] (.setObject s (inc i) i))
                                                   (.executeUpdate s))))
            :read (bench/measure "read" 60 #(assert (= 100 (count (jdbc/fetch c "select number n from numbers(100)")))))
            :parallel (bench/measure "parallel" 16 #(let [a (future (bench/reader)) b (future (bench/reader))] @a @b)))
          (when (contains? #{:fresh :reuse :multi} id)
            ;; bench/measure runs five warmups and forty measured writes.
            (verify (swap! writes + 450)))))))
  (shutdown-agents))
