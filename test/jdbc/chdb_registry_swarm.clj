(ns jdbc.chdb-registry-swarm
  (:require [db.jdbc]
            [jdbc.core :as jdbc]
            [jdbc.proto :as proto]
            [jdbc.chdb-conformance :as t]
            [hegel.core :as h]
            [hegel.generator :as g]
            [hegel.stateful :as hs]))

(def budgets {"pr" [30 20] "nightly" [200 50] "extended" [1000 100]})

(defn property! [id scalar? body]
  (let [lane (or (System/getenv "CHDB_SWARM_LANE") "pr")
        [cases steps] (or (budgets lane) (throw (ex-info "Invalid swarm lane" {})))
        n (if scalar? (max 100 cases) cases)
        seed (System/getenv "HEGEL_SEED")
        opts (cond-> {:name (str "registry/" id) :test-cases n :database ""
                      :verbosity :quiet :derandomize? true :stateful-step-count steps}
               (seq seed) (assoc :seed (bigint seed)))
        r (h/run-test! opts (fn [_] (body)))]
    (println id (select-keys r [:seed :valid-test-cases :passed? :flaky?]))
    (when-not (and (:passed? r) (not (:flaky? r)) (>= (:valid-test-cases r) n))
      (throw (ex-info (str "Failed registry property " id) r)))))

(defn machine! [initial rules invariant]
  (hs/run! {:initial-state initial :rules rules
            :invariants [(hs/invariant :agrees-with-model invariant)]}))

(defn- sample [] (h/draw! (g/integer -1000000 1000000)))

(defn- scalars! []
  (let [n (sample)
        text (h/draw! (g/string {:max-size 36 :alphabet "abcλ😀09 ?'/-"}))]
    (with-open [c (jdbc/connection t/uri)]
      (t/check! :bindings {:n n :s text :q "?"}
                (jdbc/fetch-one c ["select ? n, ? s, '?' q" n text])))))

(defn- lifecycle! []
  (let [live (atom (jdbc/connection t/uri))
        close (fn [s] (.close @live) (assoc s :closed true))]
    (try
      (machine!
       {:closed false}
       [(hs/rule :close close)
        (hs/rule :reopen
                 (fn [s]
                   (let [old @live]
                     (.close old)
                     (reset! live (jdbc/connection t/uri))
                     (t/rejects! :stale #(t/scalar old 1))
                     (assoc s :closed false))))
        (hs/rule :query
                 (fn [{:keys [closed] :as s}]
                   (if closed (t/rejects! :closed #(t/scalar @live 7))
                       (t/check! :still-open 7 (t/scalar @live 7)))
                   s))]
       #(= (:closed %) (.isClosed (proto/connection @live))))
      (finally (.close @live)))))

(defn- statements! []
  (with-open [c (jdbc/connection t/uri)
              a (.prepareStatement (proto/connection c) "select ? n")
              b (.prepareStatement (proto/connection c) "select ? n")]
    (let [bind (fn [s i]
                 (let [n (sample)]
                   (.setObject (nth [a b] i) 1 n)
                   (assoc s i n)))
          read-one (fn [stmt]
                     (with-open [r (.executeQuery stmt)]
                       (.next r)
                       (.getObject r 1)))]
      (.setObject a 1 1)
      (.setObject b 1 2)
      (machine! [1 2] [(hs/rule :bind-a #(bind % 0))
                       (hs/rule :bind-b #(bind % 1))
                       (hs/rule :reuse identity)]
                #(= % [(read-one a) (read-one b)])))))

(defn- rows! []
  (with-open [c (jdbc/connection t/uri)]
    (jdbc/execute! c "create temporary table model_rows (n Int64) engine=Memory")
    (machine!
     []
     [(hs/rule :insert
               (fn [s]
                 (let [n (sample)]
                   (t/check! :count 1 (jdbc/execute! c ["insert into model_rows values (?)" n]))
                   (conj s n))))
      (hs/rule :truncate (fn [_] (jdbc/execute! c "truncate table model_rows") []))
      (hs/rule :query identity)]
     #(= (sort %) (map :n (jdbc/fetch c "select n from model_rows order by n"))))))

(defn- databases! []
  (with-open [a (jdbc/connection {:vendor "chdb" :database "suite_a"})
              b (jdbc/connection {:vendor "chdb" :database "suite_b"})]
    (let [current #(:db (jdbc/fetch-one % "select currentDatabase() db"))]
      (machine! ["suite_a" "suite_b"]
                [(hs/rule :use-a (fn [s] (jdbc/execute! a "use suite_a") (assoc s 0 "suite_a")))
                 (hs/rule :use-b (fn [s] (jdbc/execute! a "use suite_b") (assoc s 0 "suite_b")))
                 (hs/rule :default (fn [s] (jdbc/execute! b "use default") (assoc s 1 "default")))]
                #(= % [(current a) (current b)])))))

(defn- failures! []
  (with-open [c (jdbc/connection t/uri)]
    (machine! :ready
              [(hs/rule :binding (fn [s] (t/rejects! :bad-bind #(t/scalar c nil)) s))
               (hs/rule :syntax (fn [s] (t/rejects! :bad-sql #(jdbc/fetch c "select (")) s))
               (hs/rule :invalid-open
                        (fn [s] (t/rejects! :bad-db #(jdbc/connection {:vendor "chdb" :database "-"})) s))]
              (fn [_] (= 1 (t/scalar c 1))))))

(defn- reduction! []
  (with-open [c (jdbc/connection t/uri)]
    (machine! :ready
              (mapv (fn [m] (hs/rule m (fn [s] (t/reduce-check! c m) s))) [:all :early :throw])
              (fn [_] (= 1 (t/scalar c 1))))))

(defn exercise! []
  (property! "scalars" true scalars!)
  (doseq [[id f] [["lifecycle" lifecycle!] ["statements" statements!] ["rows" rows!]
                  ["databases" databases!] ["failure-recovery" failures!] ["reduction" reduction!]]]
    (property! id false f)))

;; Enable only on revisions with consume-on-failure and clearBatch support.
(defn- batches! [prepared?]
  (with-open [c (jdbc/connection t/uri)]
    (jdbc/execute! c "create temporary table batch_rows (n Int64) engine=Memory")
    (with-open [s (if prepared?
                    (.prepareStatement (proto/connection c) "insert into batch_rows select toInt64(?)")
                    (.createStatement (proto/connection c)))]
      (let [add (fn [state n]
                  (if prepared?
                    (do (.setObject s 1 (str n)) (.addBatch s))
                    (.addBatch s (str "insert into batch_rows select toInt64('" n "')")))
                  (update state :pending conj n))
            submit (fn [{:keys [pending accepted]}]
                     (let [prefix (take-while number? pending)
                           actual (try (vec (.executeBatch s))
                                       (catch java.sql.BatchUpdateException _ :failed))]
                       (t/check! :submission
                                 (if (= pending prefix) (vec (repeat (count pending) 1)) :failed)
                                 actual)
                       {:accepted (into accepted prefix) :pending []}))]
        (machine!
         {:accepted [] :pending []}
         [(hs/rule :enqueue #(add % (sample)))
          (hs/rule :clear (fn [m] (.clearBatch s) (assoc m :pending [])))
          (hs/rule :submit submit)
          (hs/rule :repeat #(submit (submit %)))
          (hs/rule :recover #(-> % (add 1) (add "bad") (add 2) submit (add 3) submit))]
         #(= (sort (:accepted %)) (map :n (jdbc/fetch c "select n from batch_rows order by n"))))))))

(defn batch-properties! []
  (property! "prepared-batches" false #(batches! true))
  (property! "plain-batches" false #(batches! false)))
