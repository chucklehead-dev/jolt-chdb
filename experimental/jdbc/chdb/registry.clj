(ns jdbc.chdb.registry
  "Experimental upstream DB registration. Ordinary JDBC only.
  Never request generated keys or transactions on the unpatched shim."
  (:require [db.jdbc]
            [db.jdbc-shim :as shim]
            [jdbc.chdb.engine :as engine]
            [jdbc.chdb.native :as native]))

(defrecord TypedParam [type value]
  engine/ExplicitParameter
  (parameter-pair [_] [type value]))

(defn typed-param [type value]
  (let [[t v] (engine/checked-parameter type value)]
    (->TypedParam t v)))

;; Adapter budget for generated multi-row statements, not an engine limit.
(def max-parameters 65535)

(defn- execute [handle sql params]
  (when (> (count params) max-parameters)
    (throw (ex-info "chDB adapter parameter limit exceeded" {:jdbc/sql-error true})))
  (engine/execute-any handle sql params))

(defn- unsupported [& _]
  (throw (ex-info "Unsupported chDB session setting"
                  {:jdbc/sql-error true :jdbc/sql-state "0A000"})))

(def registration
  {:uri-prefixes ["chdb:"]
   :vendor-names #{"chdb"}
   :product-name "ClickHouse (chDB)"
   :connect engine/open-spec!
   :close native/close!
   :valid? (fn [h] (not @(:closed? h)))
   :query-raw (fn [h sql params] (select-keys (execute h sql params) [:labels :rows]))
   :update (fn [h sql params] (:count (execute h sql params)))
   :execute-any execute
   ;; Ordered and non-atomic. Stop at the first failure.
   :execute-batch (fn [h sql groups] (mapv #(execute h sql %) groups))
   :max-params (constantly max-parameters)
   :isolation 0
   :set-isolation! unsupported
   :set-read-only! (fn [_ flag] (when flag (unsupported)))
   :returning? false
   :transactions :none
   :generated-keys :none})

(shim/register-driver! :chdb registration)
