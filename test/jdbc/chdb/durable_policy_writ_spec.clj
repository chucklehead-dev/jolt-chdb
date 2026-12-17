(ns jdbc.chdb.durable-policy-writ-spec
  "Generated-law contract for the Durable V1 admission boundary."
  (:require [jdbc.chdb.durable-policy-writ]
            [writ.spec :refer [ann data law spec]]))

(spec jdbc.chdb.durable-policy-writ)

(data QueryClass ReadOnly Mutating MutatingGlobal Control Unknown)
(data Operation Query Execute)
(data StatementCount Zero One (Many Nat))
(data Analysis (Analysis QueryClass StatementCount Bool Bool Bool))
(data Reason InvalidAnalysis WrongStatementCount QueryClassRejected
  TargetDatabase DatabaseLifecycle Secrets)
(data Decision Accepted (Rejected Reason))

(ann authorize [Operation Analysis -> Decision])

(defn analysis-class [analysis] (nth analysis 1))
(defn statement-count [analysis] (nth analysis 2))
(defn has-secrets? [analysis] (nth analysis 3))
(defn target-contained? [analysis] (nth analysis 4))
(defn changes-lifecycle? [analysis] (nth analysis 5))

(law accepted-query-is-one-read-only-statement
  (forall [analysis Analysis]
    (=> (= [:Accepted] (authorize [:Query] analysis))
        (and (= [:ReadOnly] (analysis-class analysis))
             (= [:One] (statement-count analysis))))))

(law accepted-execute-is-one-contained-plain-mutation
  (forall [analysis Analysis]
    (=> (= [:Accepted] (authorize [:Execute] analysis))
        (and (= [:Mutating] (analysis-class analysis))
             (= [:One] (statement-count analysis))
             (target-contained? analysis)
             (not (changes-lifecycle? analysis))
             (not (has-secrets? analysis))))))

(law one-read-only-statement-is-accepted
  (forall [analysis Analysis]
    (=> (and (= [:ReadOnly] (analysis-class analysis))
             (= [:One] (statement-count analysis)))
        (= [:Accepted] (authorize [:Query] analysis)))))

(law one-contained-plain-mutation-is-accepted
  (forall [analysis Analysis]
    (=> (and (= [:Mutating] (analysis-class analysis))
             (= [:One] (statement-count analysis))
             (target-contained? analysis)
             (not (changes-lifecycle? analysis))
             (not (has-secrets? analysis)))
        (= [:Accepted] (authorize [:Execute] analysis)))))

(law secret-bearing-execute-is-rejected
  (forall [analysis Analysis]
    (=> (has-secrets? analysis)
        (not= [:Accepted] (authorize [:Execute] analysis)))))

(law cross-database-execute-is-rejected
  (forall [analysis Analysis]
    (=> (not (target-contained? analysis))
        (not= [:Accepted] (authorize [:Execute] analysis)))))

(law database-lifecycle-execute-is-rejected
  (forall [analysis Analysis]
    (=> (changes-lifecycle? analysis)
        (not= [:Accepted] (authorize [:Execute] analysis)))))

(law otherwise-valid-secret-execute-names-secrets
  (forall [analysis Analysis]
    (=> (and (= [:Mutating] (analysis-class analysis))
             (= [:One] (statement-count analysis))
             (target-contained? analysis)
             (not (changes-lifecycle? analysis))
             (has-secrets? analysis))
        (= [:Rejected [:Secrets]] (authorize [:Execute] analysis)))))

(law otherwise-valid-cross-database-execute-names-target
  (forall [analysis Analysis]
    (=> (and (= [:Mutating] (analysis-class analysis))
             (= [:One] (statement-count analysis))
             (not (target-contained? analysis))
             (not (changes-lifecycle? analysis))
             (not (has-secrets? analysis)))
        (= [:Rejected [:TargetDatabase]]
           (authorize [:Execute] analysis)))))

(law otherwise-valid-lifecycle-execute-names-lifecycle
  (forall [analysis Analysis]
    (=> (and (= [:Mutating] (analysis-class analysis))
             (= [:One] (statement-count analysis))
             (target-contained? analysis)
             (changes-lifecycle? analysis)
             (not (has-secrets? analysis)))
        (= [:Rejected [:DatabaseLifecycle]]
           (authorize [:Execute] analysis)))))
