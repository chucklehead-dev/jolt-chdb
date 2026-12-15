(ns jdbc.chdb.capabilities
  (:require [db.jdbc]
            [db.jdbc-shim :as shim]
            [db.datasource :as pool]
            [hegel.stateful :as hs]
            [jdbc.chdb.registry :as registry]
            [jdbc.chdb-conformance :as t]
            [jdbc.core :as jdbc]
            [jdbc.proto :as proto]
            [next.jdbc :as next]))

(defn characterize! [patched?]
  ;; A distinct vendor with no native handles. Never send these requests to chDB.
  (let [calls (atom [])
        record (fn [_ sql _] (swap! calls conj sql) {:labels [] :rows [] :count 1})
        spec {:vendor "probe" :name "memory"}
        sql "insert into t values (1)"]
    (shim/register-driver!
     :probe (assoc registry/registration
                   :uri-prefixes ["probe:"] :vendor-names #{"probe"}
                   :connect (fn [_] {:closed? (atom false)}) :close (constantly nil)
                   :execute-any record :query-raw record
                   :update (fn [h s p] (:count (record h s p)))
                   :execute-batch (fn [h s groups] (mapv #(record h s %) groups))))
    (doseq [[op text request]
            [[:autocommit "BEGIN" #(.setAutoCommit % false)]
             [:commit "COMMIT" #(.commit %)]
             [:rollback "ROLLBACK" #(.rollback %)]
             [:savepoint "SAVEPOINT probe" #(.setSavepoint % "probe")]
             [:keys sql #(with-open [s (.prepareStatement % sql 1)] (.executeUpdate s))]
             [:keys-batch sql #(with-open [s (.prepareStatement % sql 1)]
                                 (.addBatch s) (.executeBatch s))]
             [:next-keys sql (fn [_] (next/execute! spec [sql] {:return-keys true}))]
             [:next-batch sql (fn [_] (next/execute-batch! spec sql [[]] {:return-generated-keys true}))]]]
      (with-open [c (jdbc/connection spec)]
        (reset! calls [])
        (let [err (t/failure #(request (proto/connection c)))]
          (t/check! op (if patched? [] [text]) @calls)
          (t/check! op patched? (instance? java.sql.SQLException err))
          (when (and (not patched?) err) (throw err))
          (println :capability op (if patched? :rejected-before-sql :blocked-sql-observed)))))))

(defn pool-case! [body]
  (let [ds (pool/pooled-datasource t/uri {:max-size 1})
        borrow #(pool/acquire ds 1000)]
    (try
      (let [first-lease (borrow)]
        (try
          (.close first-lease)
          (with-open [second-lease (borrow)]
            (t/rejects! :returned #(t/scalar first-lease 1))
            (t/check! :live 2 (t/scalar second-lease 2))
            (body first-lease second-lease))
          (finally (.close first-lease))))
      (finally (pool/close-datasource ds)))))

(defn verify! [patched?]
  (characterize! patched?)
  (pool-case! (fn [_ _] nil))
  (with-open [c (jdbc/connection t/uri)]
    (let [raw (proto/connection c)]
      (t/rejects! :read-only #(.setReadOnly raw true))
      (t/check! :unchanged false (.isReadOnly raw))
      (t/rejects! :isolation #(.setTransactionIsolation raw 4))
      (t/check! :none 0 (.getTransactionIsolation raw))
      (t/rejects! :parameter-limit
                  #((:execute-any registry/registration) nil "select 1"
                    (repeat (inc registry/max-parameters) 0))))
    (jdbc/execute! c "create table batch_probe (n Int64) engine=Memory")
    (with-open [s (.prepareStatement (proto/connection c) "insert into batch_probe values (?)")]
      (doseq [v [1 "bad" 3]] (.setObject s 1 v) (.addBatch s))
      (t/rejects! :batch-failure #(.executeBatch s)))
    (t/check! :partial-batch [{:n 1}] (jdbc/fetch c "select n from batch_probe"))))

(defn leases! []
  (let [ds (pool/pooled-datasource t/uri {:max-size 1})
        live (atom (pool/acquire ds 1000))]
    (try
      (hs/run!
       {:initial-state {:old nil}
        :rules [(hs/rule :reborrow
                         (fn [_]
                           (let [old @live]
                             (.close old)
                             (reset! live (pool/acquire ds 1000))
                             {:old old})))
                (hs/rule :return-again
                         (fn [{:keys [old] :as s}] (when old (.close old)) s))
                (hs/rule :use identity)]
        :invariants [(hs/invariant
                      :exclusive
                      (fn [{:keys [old]}]
                        (and (= 1 (:in-use (pool/stats ds)))
                             (= 3 (t/scalar @live 3))
                             (or (nil? old) (some? (t/failure #(t/scalar old 4)))))))]})
      (finally (.close @live) (pool/close-datasource ds)))))
