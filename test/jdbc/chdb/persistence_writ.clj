(ns jdbc.chdb.persistence-writ
  "Real disposable chDB workflow used by the Writ/Hegel qualification."
  (:require [jdbc.core :as jdbc]
            [jdbc.chdb]
            [writ.run :as run]))

(defonce ^:private database-sequence (atom 0))
(def fixtures-opened (atom 0))
(def fixtures-torn-down (atom 0))

(defn- database-name []
  (str "writ_hegel_" (swap! database-sequence inc)))

(defn fixture [drift?]
  (swap! fixtures-opened inc)
  {:connection (atom nil)
   :database (database-name)
   :drift? drift?
   :torn-down? (atom false)})

(defn- connection [] @(:connection run/*resources*))
(defn- database [] (:database run/*resources*))

(defn open-connection [input]
  (reset! (:connection run/*resources*)
          (jdbc/connection {:vendor "chdb"
                            :name ":memory:"
                            :database (database)}))
  [:opened input])

(defn create-table [input]
  (jdbc/execute!
   (connection)
   "create table persisted (value Int64, label String) engine=Memory")
  [:created input])

(defn insert-row [input]
  (jdbc/execute!
   (connection)
   ["insert into persisted values (?, ?)"
    (cond-> (:value input) (:drift? run/*resources*) inc)
    (:label input)])
  [:inserted input])

(defn close-after-insert [input]
  (.close (connection))
  (reset! (:connection run/*resources*) nil)
  [:closed input])

(defn reopen-connection [input]
  (reset! (:connection run/*resources*)
          (jdbc/connection {:vendor "chdb"
                            :name ":memory:"
                            :database (database)}))
  [:reopened input])

(defn read-row [input]
  (let [row (jdbc/fetch-one
             (connection)
             "select value, label from persisted")]
    [:read (assoc input
                  :observed-value (:value row)
                  :observed-label (:label row))]))

(defn drop-table [state]
  (jdbc/execute! (connection) "drop table persisted")
  [:dropped state])

(defn close-connection [state]
  (.close (connection))
  [:closed state])

(defn teardown! [{:keys [connection database torn-down?]}]
  (when (compare-and-set! torn-down? false true)
    (try
      (when-let [active @connection]
        ;; jdbc.core connections guarantee idempotent close, not the full
        ;; java.sql.Connection isClosed surface.
        (try
          (.close active)
          (finally
            (reset! connection nil))))
      (finally
        ;; Use the same map form as candidate connections so db's URI parser
        ;; cannot reinterpret the process-immutable storage identity.
        (with-open [admin (jdbc/connection {:vendor "chdb"
                                            :name ":memory:"})]
          (jdbc/execute! admin (str "drop database if exists `" database "`")))
        (swap! fixtures-torn-down inc)))))

(defn reset-fixture-counts! []
  (reset! fixtures-opened 0)
  (reset! fixtures-torn-down 0))

(defn trace! [target fixture input]
  (run/trace-of (run/run target fixture input)))
