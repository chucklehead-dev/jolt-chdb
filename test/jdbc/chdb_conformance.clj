(ns jdbc.chdb-conformance
  "Load exactly one adapter before running this suite."
  (:require [db.jdbc]
            [jdbc.core :as jdbc]
            [jdbc.proto :as proto]
            [next.jdbc :as next]
            [jdbc.chdb.native :as native]
            [clojure.string :as str]))

(def uri "chdb::memory:")

(defn check! [origin expected actual]
  (when-not (= expected actual)
    (throw (ex-info (str "Conformance mismatch: " origin)
                    {:hegel/origin (str origin) :expected expected :actual actual}))))

(defn failure [f]
  (try (f) nil (catch Exception e e)))

(defn rejects! [origin f]
  (check! origin true (some? (failure f))))

(defn scalar [c n]
  (:n (jdbc/fetch-one c ["select ? as n" n])))

(defn reduce-check! [c mode]
  (let [seen (atom 0)
        run #(reduce (fn [acc {:keys [n]}]
                       (swap! seen inc)
                       (case mode
                         :throw (throw (ex-info "stop" {:stop true}))
                         :early (reduced n)
                         (+ acc n)))
                     0 (next/plan c ["select number n from numbers(4) order by n"]))]
    (case mode
      :throw (check! :reducer-error true (:stop (ex-data (failure run))))
      :early (check! :first 0 (run))
      :all (check! :sum 6 (run)))
    (check! :calls (if (= mode :all) 4 1) @seen)
    (check! :reusable 42 (scalar c 42))))

(defn ordinary! [typed]
  (let [effects (atom 0)]
    (with-redefs [native/open! (fn [& _] (swap! effects inc))]
      (rejects! :identifier #(jdbc/connection {:vendor "chdb" :database "bad-name"})))
    (check! :pre-open 0 @effects))
  (doseq [spec [uri {:vendor "chdb" :name ":memory:"}
                {:dbtype "chdb" :dbname ":memory:"}
                {:subprotocol "chdb" :subname ":memory:"}]]
    (with-open [c (jdbc/connection spec)]
      (check! :scalar 17 (scalar c 17))
      (check! :metadata "ClickHouse (chDB)"
              (.getDatabaseProductName (.getMetaData (proto/connection c))))))
  (with-open [c (java.sql.DriverManager/getConnection "jdbc:chdb::memory:")]
    (check! :manager false (.isClosed c)))
  (check! :next {:n 23} (next/execute-one! {:dbtype "chdb" :dbname ":memory:"} ["select ? n" 23]))
  (with-open [c (jdbc/connection uri)]
    (check! :labels [["z" "a"] [2 3]]
            (jdbc/fetch c "select 2 z, 3 a" {:as-rows? true :header? true}))
    (check! :empty [] (jdbc/fetch c "select 1 where 0"))
    (check! :nullable {:n nil} (jdbc/fetch-one c ["select ? n" (typed "Nullable(String)" nil)]))
    (check! :binary "00FF3F" (:b (jdbc/fetch-one c ["select hex(?) b" (byte-array [0 -1 63])])))
    (check! :double 1.25 (scalar c 1.25))
    (check! :ddl 0 (jdbc/execute! c "create table registry_rows (n Int64) engine=Memory"))
    (check! :insert 1 (jdbc/execute! c ["insert into registry_rows values (?)" 1]))
    (with-open [s (.prepareStatement (proto/connection c) "insert into registry_rows values (?)")]
      (doseq [n [2 3]] (.setObject s 1 n) (.addBatch s))
      (check! :batch [1 1] (vec (.executeBatch s))))
    (check! :once [1 2 3] (mapv :n (jdbc/fetch c "select n from registry_rows order by n")))
    (let [err (failure #(jdbc/fetch c "select no_such_registry_column"))]
      (check! :sql-error true (instance? java.sql.SQLException err)))
    (let [err (failure #(scalar c {:secret "sentinel-value"}))]
      (check! :invalid true (some? err))
      (check! :redacted false (str/includes? (str (ex-message err) (ex-data err)) "sentinel-value")))
    (doseq [mode [:all :early :throw]] (reduce-check! c mode))
    (let [s (.prepareStatement (proto/connection c) "select 1")]
      (.close c)
      (.close c)
      (rejects! :closed #(scalar c 1))
      (rejects! :stale-statement #(.executeQuery s))))
  (println :ordinary-jdbc :passed))

(defn batch-reuse! [provider]
  ;; Characterize a fork defect explicitly. Never rely on replay for application logic.
  (with-open [c (jdbc/connection uri)]
    (jdbc/execute! c "create temporary table reuse_probe (n Int64) engine=Memory")
    (with-open [s (.prepareStatement (proto/connection c) "insert into reuse_probe values (?)")]
      (doseq [n [1 2]]
        (.setObject s 1 n)
        (.addBatch s)
        (.executeBatch s)))
    (let [rows (mapv :n (jdbc/fetch c "select n from reuse_probe order by n"))]
      (check! :reuse (if (= :fork provider) [1 1 2] [1 2]) rows)
      (println :batch-reuse provider rows))))

(defn mutation-controls! []
  ;; Force the same comparisons used in the suite to reject bad observations.
  (let [missed (fn [id f]
                 (let [e (failure f)]
                   (check! :mutation-detected (str id) (:hegel/origin (ex-data e)))))]
    (missed :stale #(rejects! :stale (constantly 1)))
    (with-open [c (jdbc/connection uri)]
      (jdbc/execute! c "create temporary table mutation_rows (n Int64) engine=Memory")
      (let [observe #(mapv :n (jdbc/fetch c "select n from mutation_rows order by n"))
            insert #(jdbc/execute! c "insert into mutation_rows values (1)")]
        (missed :lost #(check! :lost [1] (observe)))
        (insert)
        (insert)
        (missed :duplicate #(check! :duplicate [1] (observe))))
      (let [real-destroy native/chdb-destroy-query-result
            releases (atom 0)]
        (with-redefs [native/chdb-destroy-query-result
                      (fn [r] (swap! releases inc) (real-destroy r))]
          (check! :parameter 3 (scalar c 3))
          (missed :leaked-bind #(check! :leaked-bind 4 (scalar c 3)))
          (check! :release 2 @releases)
          ;; Mutate the receipt without actually leaking a live native buffer.
          (missed :missing-cleanup #(check! :missing-cleanup 2 (dec @releases))))))))
