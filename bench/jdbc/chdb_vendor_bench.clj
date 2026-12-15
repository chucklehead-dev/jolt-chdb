(ns jdbc.chdb-vendor-bench
  (:require [db.jdbc]
            [jdbc.core :as jdbc]
            [jdbc.chdb-registry-bench :as bench]))

(defn -main [& [provider]]
  (let [proto? (= provider "prototype")
        _ (require (if proto? 'jdbc.chdb.vendor 'jdbc.chdb))
        _ (when proto? ((resolve 'jdbc.chdb.vendor/install!)))
        export (if proto? (resolve 'jdbc.chdb.vendor/query-bytes)
                   (resolve 'jdbc.chdb/query-bytes))
        insert (if proto? (resolve 'jdbc.chdb.vendor/insert-rows!)
                   (resolve 'jdbc.chdb/stream-insert!))
        chunks [(apply str (repeat 1000 "{\"n\":7}\n"))]]
    (with-open [c (jdbc/connection bench/uri)]
      (doseq [format [:parquet :arrow]]
        (let [r (export c "select number n from numbers(10000)"
                        {:format format :max-rows 10000 :max-bytes 1048576})]
          (println "BYTES" (name format) (:byte-count r)))
        (bench/measure (name format) 30
                       #(let [r (export c "select number n from numbers(10000)"
                                        {:format format :max-rows 10000 :max-bytes 1048576})]
                          (assert (= (:byte-count r) (alength (:bytes r))))
                          (assert (pos? (:byte-count r))))))
      (jdbc/execute! c "create table vendor_rows (n Int64) engine=Memory")
      (println "BYTES" "insert-1000" (count (first chunks)))
      (bench/measure "insert-1000" 30 #(insert c "insert into vendor_rows" chunks))
      (assert (= 35000 (:n (jdbc/fetch-one c "select count() n from vendor_rows")))))))
