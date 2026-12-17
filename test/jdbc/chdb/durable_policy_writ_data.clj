(ns jdbc.chdb.durable-policy-writ-data
  "Translation between Writ constructors and the production policy map.")

(def ^:private query-classes
  {:ReadOnly :read-only
   :Mutating :mutating
   :MutatingGlobal :mutating-global
   :Control :control
   :Unknown :unknown})

(defn- statement-count [[tag value]]
  (case tag
    :Zero 0
    :One 1
    :Many (+ 2 value)))

(defn analysis-map
  "Translate one valid Writ Analysis value to the production policy map."
  [[_ query-class count-value has-secrets
    writes-only-target-database changes-database-lifecycle]]
  {:query-class (get query-classes (first query-class))
   :statement-count (statement-count count-value)
   :has-secrets has-secrets
   :writes-only-target-database writes-only-target-database
   :changes-database-lifecycle changes-database-lifecycle})
