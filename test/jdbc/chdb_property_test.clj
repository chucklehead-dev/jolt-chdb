(ns jdbc.chdb-property-test
  (:require [clojure.data.json :as json]
            [db.export :as export]
            [hegel.core :as h]
            [hegel.generator :as g]
            [hegel.stateful :as hs]
            [jdbc.chdb :as chdb]
            [jdbc.chdb.byte-copy :as byte-copy]
            [jolt.ffi :as ffi]
            [jdbc.core :as jdbc]))

(def ^:private base-options
  {:database ""
   :derandomize? true
   :verbosity :quiet})

(defn- fail! [origin message data]
  (throw (ex-info message (assoc data :hegel/origin origin))))

(defn- require! [origin expected actual]
  (when-not (= expected actual)
    (fail! origin "property assertion failed"
           {:expected expected :actual actual})))

(defn- throws? [f]
  (try (f) false (catch Throwable _ true)))

(defn- run-property! [name options body]
  (let [seed (System/getenv "HEGEL_SEED")
        options (cond-> (merge base-options {:name name} options)
                  (seq seed) (assoc :seed (bigint seed)))
        result (h/run-test! options body)]
    (println "  hegel" name "seed" (:seed result)
             "valid" (:valid-test-cases result))
    (when-not (and (:passed? result) (not (:flaky? result))
                   (pos? (:valid-test-cases result)))
      (throw (ex-info (str "Hegel property failed: " name) result)))
    result))

(defn- bytes->hex [value]
  (let [digits "0123456789ABCDEF"]
    (apply str
           (mapcat (fn [b]
                     (let [n (bit-and (int b) 255)]
                       [(nth digits (quot n 16)) (nth digits (mod n 16))]))
                   value))))

(defn- scalar-roundtrips! []
  (run-property!
   "chdb/scalar-roundtrips"
   {:test-cases 24}
   (fn [_]
     (let [i (h/draw! (g/integer -1000000000000 1000000000000))
           b (h/draw! (g/boolean))
           s (h/draw! (g/string {:max-size 48
                                 :alphabet "abcXYZ09 ?'\\\"-_/lambda-λ😀"}))
           payload (h/draw! (g/bytes {:max-size 64}))]
       (with-open [conn (jdbc/connection "chdb::memory:")]
         (let [row (jdbc/fetch-one
                    conn
                    ["select ? as i, ? as b, ? as s, hex(?) as h, isNull(?) as n"
                     i b s payload (chdb/typed-param "Nullable(String)" nil)])]
           (require! "chdb/scalar/integer" i (:i row))
           (require! "chdb/scalar/boolean" b (:b row))
           (require! "chdb/scalar/string" s (:s row))
           (require! "chdb/scalar/binary" (bytes->hex payload) (:h row))
           (require! "chdb/scalar/null" 1 (:n row))))))))

(def ^:private lexical-queries
  ["select ? as value, '?' as literal"
   "select ? as value /* ? */"
   "select ? as value -- ?\n"
   "select /* ? */ ? as value /* ? */"
   "select 'it''s ?' as literal, ? as value"
   "select ? as value, 1 as `?`"
   "select ? as value, 1 as \"?\""])

(defn- placeholder-lexing! []
  (run-property!
   "chdb/placeholder-lexical-contexts"
   {:test-cases 20}
   (fn [_]
     (let [query (h/draw! (g/sampled-from lexical-queries))
           value (h/draw! (g/string {:max-size 32
                                     :alphabet "abcXYZ09 ?'\\\"-_λ😀"}))]
       (with-open [conn (jdbc/connection "chdb::memory:")]
         (require! "chdb/placeholders/value" value
                   (:value (jdbc/fetch-one conn [query value]))))))))

(defn- encoded-query-bounds! []
  (run-property!
   "chdb/encoded-query-bounds"
   {:test-cases 32}
   (fn [_]
     (let [format (h/draw! (g/sampled-from [:arrow :parquet :csv nil]))
           api (h/draw! (g/sampled-from [:compatibility :generic]))
           max-rows (h/draw! (g/sampled-from
                              [0 1 2 chdb/max-encoded-result-rows
                               (inc chdb/max-encoded-result-rows)]))
           max-bytes (h/draw! (g/sampled-from
                               [0 1048576 chdb/max-encoded-result-bytes
                                (inc chdb/max-encoded-result-bytes)]))
           valid? (and (contains? #{:arrow :parquet} format)
                       (<= 1 max-rows chdb/max-encoded-result-rows)
                       (<= 1 max-bytes chdb/max-encoded-result-bytes))]
       ;; Every case owns a fresh public connection on the same process anchor;
       ;; this query is stateless, so shrink replay begins from equivalent SQL
       ;; state without assuming last-close resets the in-memory engine.
       (with-open [conn (jdbc/connection "chdb::memory:")]
         (let [outcome (try
                         {:result ((case api
                                     :compatibility chdb/query-bytes
                                     :generic export/query-bytes)
                                   conn
                                   ["select throwIf(? != 17), ? as value"
                                    17 "property"]
                                   {:format format :max-rows max-rows
                                    :max-bytes max-bytes})}
                         (catch Throwable error {:error error}))]
           (require! "chdb/encoded-bounds/acceptance"
                     valid? (contains? outcome :result))
           (when valid?
             (let [result (:result outcome)
                   expected (if (= format :arrow) "ARROW1" "PAR1")
                   width (count expected)
                   actual (apply str
                                 (map #(char (bit-and (int %) 255))
                                      (take width (:bytes result))))]
               (require! "chdb/encoded-bounds/format" expected actual)
               (require! "chdb/encoded-bounds/owned-length"
                         (:byte-count result) (alength (:bytes result)))
               (require! "chdb/encoded-bounds/public-result-keys"
                         #{:format :content-type :extension :byte-count :bytes}
                         (set (keys result)))))))))))

(defn- stream-chunkings! []
  (run-property!
   "chdb/stream-chunkings"
   {:test-cases 14}
   (fn [_]
     (let [ids (h/draw! (g/vector {:max-size 20} (g/integer -100000 100000)))
           payload (apply str (map #(str (json/write-str {:id %}) "\n") ids))
           octets (vec (.getBytes payload "UTF-8"))
           chunks (h/draw! (g/chunkings octets))]
       (with-open [conn (jdbc/connection "chdb::memory:")]
         ;; Hegel runs and shrink replays share the process-lifetime in-memory
         ;; engine. Reset this property's own table explicitly; relying on the
         ;; public connection becoming native last-close is the causal mutant.
         (jdbc/execute! conn "drop table if exists streamed_property")
         (try
           (jdbc/execute! conn
                          "create table streamed_property (id Int64) engine=Memory")
           (chdb/stream-insert! conn "insert into streamed_property"
                                (mapv #(byte-array (map int %)) chunks))
           (require! "chdb/stream/chunk-boundaries" (sort ids)
                     (mapv :id (jdbc/fetch
                                conn
                                "select id from streamed_property order by id")))
           (finally
             (jdbc/execute! conn "drop table if exists streamed_property"))))))))

(defn- lifecycle-swarm! []
  (run-property!
   "chdb/lifecycle-swarm"
   {:test-cases 10 :stateful-step-count 12}
   (fn [_]
     (let [conn (jdbc/connection "chdb::memory:")]
       (try
         (hs/run!
          {:initial-state {:conn conn :closed? false}
           :rules
           [(hs/rule
             :query
             (fn [{:keys [conn closed?] :as state}]
               (if closed?
                 (require! "chdb/lifecycle/query-after-close" true
                           (throws? #(jdbc/fetch conn "select 1")))
                 (require! "chdb/lifecycle/query-open" 1
                           (:n (jdbc/fetch-one conn "select 1 n"))))
               state))
            (hs/rule
             :close
             (fn [{:keys [conn] :as state}]
               (.close conn)
               (assoc state :closed? true)))
            (hs/rule
             :idempotent-close
             (fn [{:keys [conn] :as state}]
               (.close conn)
               (.close conn)
               (assoc state :closed? true)))]
           :invariants
           [(hs/invariant :state-shape #(boolean? (:closed? %)))]})
         (.close conn)
         (require! "chdb/lifecycle/mandatory-use-after-close" true
                   (throws? #(jdbc/fetch conn "select 1")))
         (finally
           (.close conn)))))))

(defn- prefix-copies! []
  (run-property!
   "chdb/ffi-prefix-copies" {:test-cases 64}
   (fn [_]
     (let [input (h/draw! (g/bytes {:max-size 256}))
           before (vec input)
           n (h/draw! (g/integer 0 (alength input)))
           size (+ n 2)
           expected (vec (concat [91] (take n before) [91]))]
       (doseq [write! [byte-copy/write-ffi-prefix! byte-copy/write-prefix!]]
         (ffi/with-alloc [p size]
           (ffi/write-array p (byte-array (repeat size (byte 91))))
           (require! "chdb/prefix/length" n (write! (inc p) input n))
           (require! "chdb/prefix/guards" expected (vec (ffi/read-array p :byte size)))
           (require! "chdb/prefix/source" before (vec input))))))))

(defn run-properties! []
  (println "chDB Hegel properties")
  (prefix-copies!)
  (scalar-roundtrips!)
  (placeholder-lexing!)
  (encoded-query-bounds!)
  (stream-chunkings!)
  (lifecycle-swarm!))
