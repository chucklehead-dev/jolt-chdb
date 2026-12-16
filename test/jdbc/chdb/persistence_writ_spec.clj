(ns jdbc.chdb.persistence-writ-spec
  (:require [writ.spec :refer [at graph spec]]))

(spec jdbc.chdb.persistence-writ
  {:in {:value Int :label String}
   :out {:done {:value Int :label String
                :observed-value Int :observed-label String}}})

(graph
  open-connection  {:opened create-table}
  create-table     {:created insert-row}
  insert-row       {:inserted close-after-insert}
  close-after-insert {:closed reopen-connection}
  reopen-connection {:reopened read-row}
  read-row         {:read drop-table}
  drop-table       {:dropped close-connection}
  close-connection {:closed :done})

(at drop-table
    (fn [state]
      (and (= (:value state) (:observed-value state))
           (= (:label state) (:observed-label state)))))
