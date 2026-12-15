(ns jdbc.chdb-json-each-row-test
  (:require #?(:bb [cheshire.core :as json]
               :jolt [clojure.data.json :as json]
               :clj [clojure.data.json :as json])
            [clojure.string :as str]
            [clojure.test :refer [deftest is run-tests testing]]
            [jdbc.chdb.json-each-row :as encoder]
            #?(:jolt [jolt.fibers :as fibers])))

(defn- failure-type [f]
  (try (f) nil
       (catch Throwable error (:type (ex-data error)))))

(defn- serial-payload [rows]
  (apply str (map #(str (#?(:bb json/generate-string
                           :jolt json/write-str
                           :clj json/write-str) %) "\n") rows)))

#?(:bb nil :jolt nil :clj
   (defn- blocking-value [entered release]
     (reify json/JSONWriter
       (-write [_ out _]
         (deliver entered :entered)
         @release
         (.append out "true")))))

#?(:bb nil
   :default
   (defn- throwing-value [error]
     (reify json/JSONWriter
       (-write [_ _ _] (throw error)))))

(defn- start-encode
  ([context rows] (start-encode encoder/encode-rows! context rows))
  ([encode context rows]
   (let [outcome (promise)
         thread (Thread.
                 (fn []
                   (deliver outcome
                            (try {:value (encode context rows)}
                                 (catch Throwable error {:error error})))))]
     (.start thread)
     {:thread thread :outcome outcome})))

(defn- result-text [result]
  (if (string? result) result (:payload result)))

(defn- finish-thread! [{:keys [thread outcome]}]
  (.join thread 5000)
  (is (not (.isAlive thread)) "encoding owner must terminate")
  (deref outcome 1000 ::timeout))

#?(:jolt
   (defn- gated-worker [chunk entered release]
     ;; Gate a child before row serialization, never inside data.json/mapv.
     (let [serialize @(ns-resolve 'jdbc.chdb.json-each-row 'chunk-texts)]
       (fibers/spawn
        (fn []
          (deliver entered :entered)
          @release
          (try {:value (serialize chunk)}
               (catch Throwable error {:error error})))))))

(deftest host-default-bytes-and-order
  (let [context (encoder/open-encoder {:parallelism 4})
        corpus [[]
                [{"a" "é\n\"\\"}]
                [{"a" [nil true 42] "b" {"x" "β"}}
                 {"a" "😀" "b" "\u2028"}]
                (mapv (fn [i] {"ordinal" i}) (range 3))
                (mapv (fn [i] {"ordinal" i}) (range 5))
                (mapv (fn [i] {"ordinal" i}) (range 7))
                (mapv (fn [i] {"ordinal" i "nested" {"x" (str "v" i)}})
                      (range 512))]]
    (try
      (doseq [rows corpus]
        (let [{:keys [payload utf8 byte-count]}
              (encoder/encode-rows! context rows)
              expected (serial-payload rows)]
          (is (= expected payload))
          (is (= expected (encoder/encode-text! context rows)))
          (is (= (vec (.getBytes expected "UTF-8")) (vec utf8)))
          (is (= (alength utf8) byte-count))
          #?(:bb (is (= rows
                         (mapv #(json/parse-string %)
                               (remove empty? (str/split-lines payload))))))))
      (finally (is (= :closed (encoder/close! context)))))))

#?(:jolt
   (deftest row-newline-is-written-before-single-string-extraction
     (let [context (encoder/open-encoder)
           sinks (atom [])
           value (reify json/JSONWriter
                   (-write [_ sink _]
                     (swap! sinks conj [sink (.toString sink)])
                     (.append sink "true")))]
       (try
         (with-redefs-fn
           {#'json/write-str (fn [& _] (throw (Exception. "intermediate-row-string")))}
           #(is (= "true\ntrue\n" (encoder/encode-text! context [value value]))))
         (is (= ["" ""] (mapv second @sinks)))
         (is (not (identical? (ffirst @sinks) (first (second @sinks))))
             "each row retains its own initially empty writer")
         (finally (is (= :closed (encoder/close! context))))))))

#?(:jolt
   (deftest parallel-skips-intermediate-chunk-payloads
     ;; The old worker called serial-payload four times per batch. Its exact
     ;; parent is the causal red: output remains correct but the zero-call
     ;; assertion fails. Observe only this private seam, not core str/data.json.
     (let [serial-var (ns-resolve 'jdbc.chdb.json-each-row 'serial-payload)
           original @serial-var
           calls (atom 0)
           serial (encoder/open-encoder {:parallelism 1})
           parallel (encoder/open-encoder {:parallelism 4})]
       (try
         (with-redefs-fn
           {serial-var (fn [rows] (swap! calls inc) (original rows))}
           (fn []
             (is (= "true\n" (encoder/encode-text! serial [true])))
             (is (= 1 @calls) "positive canary observes serial assembly")
             (doseq [rows [[] [true] [nil true false]
                          (mapv (fn [i] {"ordinal" i}) (range 7))]
                     encode [encoder/encode-rows! encoder/encode-text!]]
               (reset! calls 0)
               (is (= (serial-payload rows)
                      (result-text (encode parallel rows))))
               (is (zero? @calls)
                   "parallel workers must not build intermediate payloads"))))
         (finally
           (is (= :closed (encoder/close! serial)))
           (is (= :closed (encoder/close! parallel))))))))

#?(:jolt
   (deftest parallel-worker-retains-individual-row-texts
     (let [spawn @(ns-resolve 'jdbc.chdb.json-each-row 'spawn-chunk)]
       (doseq [rows [[] [nil] [true false nil]
                    (mapv (fn [i] {"ordinal" i}) (range 7))]]
         (let [outcome (fibers/join (spawn rows))
               texts (:value outcome)]
           (is (nil? (:error outcome)))
           (is (vector? texts))
           (is (= (count rows) (count texts)))
           (is (= (mapv #(serial-payload [%]) rows) texts)))))))

#?(:bb
   (deftest babashka-native-unicode-and-finite-values
     (let [context (encoder/open-encoder {:parallelism 4})]
       (try
         (is (= 1 (:effective-parallelism context)))
         (let [payload (:payload (encoder/encode-rows! context [{"x" "é"}]))]
           (is (= {"x" "é"} (json/parse-string (str/trim payload))))
           (is (not= "{\"x\":\"\\u00e9\"}\n" payload))
           (is (str/includes? payload "é")))
         (doseq [value [Double/NaN Double/POSITIVE_INFINITY
                        Double/NEGATIVE_INFINITY (Object.)]]
           (is (= :jdbc.chdb.json-each-row/unsupported-value
                  (failure-type #(encoder/encode-rows! context [{"x" value}])))))
         (is (= "{\"x\":1}\n"
                (:payload (encoder/encode-rows! context [{"x" 1}]))))
         (finally (is (= :closed (encoder/close! context))))))))

(deftest invalid-input-and-unsupported-value-do-not-poison-context
  (let [context (encoder/open-encoder {:parallelism 4})]
    (try
      (is (= :jdbc.chdb.json-each-row/invalid-rows
             (failure-type #(encoder/encode-rows! context '(1 2)))))
      (is (thrown? Throwable
                   (encoder/encode-rows! context [{"x" (Object.)}])))
      (is (= :jdbc.chdb.json-each-row/invalid-rows
             (failure-type #(encoder/encode-text! context '(1 2)))))
      (is (thrown? Throwable
                   (encoder/encode-text! context [{"x" (Object.)}])))
      (is (= "{\"x\":1}\n"
             (encoder/encode-text! context [{"x" 1}])))
      (is (= "{\"x\":1}\n"
             (:payload (encoder/encode-rows! context [{"x" 1}]))))
      (finally (is (= :closed (encoder/close! context)))))))

(deftest text-result-skips-utf8-materialization
  (doseq [parallelism [1 4]]
    (let [context (encoder/open-encoder {:parallelism parallelism})
          materialize-var (ns-resolve 'jdbc.chdb.json-each-row 'materialize-utf8)
          original @materialize-var
          calls (atom 0)
          rows [{"message" "é😀\\\"\n"}]]
      (try
        (with-redefs-fn
          {materialize-var
           (fn [payload]
             (swap! calls inc)
             (is (some? (:active @(:state context))))
             (doseq [encode [encoder/encode-rows! encoder/encode-text!]]
               (is (= :jdbc.chdb.json-each-row/busy
                      (failure-type #(encode context [])))))
             (original payload))}
          (fn []
            (let [result (encoder/encode-rows! context rows)]
              (is (= #{:payload :utf8 :byte-count} (set (keys result))))
              (is (= 1 @calls) "canary must observe the byte-producing API")
              (is (= (:payload result) (encoder/encode-text! context rows)))
              (is (= 1 @calls) "text-only encoding must skip that materializer"))))
        (finally (encoder/close! context))))))

(deftest utf8-materialization-error-and-close-remain-inside-admission
  (let [context (encoder/open-encoder {:parallelism 4})
        materialize-var (ns-resolve 'jdbc.chdb.json-each-row 'materialize-utf8)
        original @materialize-var
        error (ex-info "materialization failure" {:canary :utf8})]
    (try
      (with-redefs-fn
        {materialize-var (fn [_]
                           (is (some? (:active @(:state context))))
                           (throw error))}
        (fn []
          (is (identical? error
                         (try (encoder/encode-rows! context []) nil
                              (catch Throwable caught caught))))))
      (is (nil? (:active @(:state context))))
      (is (= "true\n" (encoder/encode-text! context [true])))
      (with-redefs-fn
        {materialize-var (fn [payload]
                           (is (= :pending (encoder/close! context 0)))
                           (original payload))}
        (fn [] (is (= "" (:payload (encoder/encode-rows! context []))))))
      (is (= :closed (encoder/close! context 0)))
      (is (= :jdbc.chdb.json-each-row/closed
             (failure-type #(encoder/encode-text! context []))))
      (finally (encoder/close! context)))))

#?(:bb nil :jolt nil
   :clj
   (deftest bounded-close-and-busy
     (doseq [encode [encoder/encode-rows! encoder/encode-text!]]
       (let [context (encoder/open-encoder {:parallelism 4})
             entered (promise)
             release (promise)
             owned (start-encode encode context [{"x" (blocking-value entered release)}])]
         (try
           (is (= :entered (deref entered 5000 ::timeout)))
           (is (= :jdbc.chdb.json-each-row/busy
                  (failure-type #(encoder/encode-rows! context []))))
           (is (= :pending (encoder/close! context 0)))
           (is (= :jdbc.chdb.json-each-row/closed
                  (failure-type #(encoder/encode-rows! context []))))
           (finally (deliver release :release)))
         (is (= "{\"x\":true}\n" (result-text (:value (finish-thread! owned)))))
         (is (= :closed (encoder/close! context 1000)))
         (is (= :closed (encoder/close! context 0)))))))

#?(:jolt
   (deftest bounded-close-and-busy
     (doseq [encode [encoder/encode-rows! encoder/encode-text!]]
       (let [context (encoder/open-encoder {:parallelism 4})
             entered (promise)
             release (promise)
             spawn-var (ns-resolve 'jdbc.chdb.json-each-row 'spawn-chunk)
             original @spawn-var
             calls (atom 0)]
         (with-redefs-fn
           {spawn-var (fn [chunk]
                        (if (= 1 (swap! calls inc))
                          (gated-worker chunk entered release)
                          (original chunk)))}
           (fn []
             (let [owned (start-encode encode context [{"x" true}])]
               (try
                 (is (= :entered (deref entered 5000 ::timeout)))
                 (is (= :jdbc.chdb.json-each-row/busy
                        (failure-type #(encoder/encode-rows! context []))))
                 (is (= :pending (encoder/close! context 0)))
                 (is (= :jdbc.chdb.json-each-row/closed
                        (failure-type #(encoder/encode-rows! context []))))
                 (finally (deliver release :release)))
               (is (= "{\"x\":true}\n"
                      (result-text (:value (finish-thread! owned)))))
               (is (= :closed (encoder/close! context 1000)))
               (is (= :closed (encoder/close! context 0))))))))))

#?(:bb
   (deftest bounded-close-and-busy-native
     (doseq [encode [encoder/encode-rows! encoder/encode-text!]]
       (let [context (encoder/open-encoder {:parallelism 4})
             entered (promise)
             release (promise)
             row-var (ns-resolve 'jdbc.chdb.json-each-row 'row-text)
             original @row-var]
         (with-redefs-fn
           {row-var (fn [row]
                      (deliver entered :entered)
                      @release
                      (original row))}
           (fn []
             (let [owned (start-encode encode context [{"x" 1}])]
               (try
                 (is (= :entered (deref entered 5000 ::timeout)))
                 (is (= :jdbc.chdb.json-each-row/busy
                        (failure-type #(encoder/encode-rows! context []))))
                 (is (= :pending (encoder/close! context 0)))
                 (is (= :jdbc.chdb.json-each-row/closed
                        (failure-type #(encoder/encode-rows! context []))))
                 (finally (deliver release :release)))
               (is (= "{\"x\":1}\n" (result-text (:value (finish-thread! owned)))))
               (is (= :closed (encoder/close! context 1000)))
               (is (= :closed (encoder/close! context 0))))))))))

(deftest option-and-close-contract
  (is (= :jdbc.chdb.json-each-row/invalid-options
         (failure-type #(encoder/open-encoder {:json-backend :unknown}))))
  (is (= :jdbc.chdb.json-each-row/invalid-options
         (failure-type #(encoder/open-encoder {:parallelism 8}))))
  (is (= :jdbc.chdb.json-each-row/invalid-options
         (failure-type #(encoder/open-encoder {:queue-size 100}))))
  (let [context (encoder/open-encoder)]
    (is (= 1 (:effective-parallelism context)))
    (is (= {:json-backend :configured :requested-parallelism 1
            :effective-parallelism 1 :source-only? false}
           (encoder/encoder-info context)))
    (is (= :jdbc.chdb.json-each-row/invalid-timeout
           (failure-type #(encoder/close! context -1))))
    (is (= :closed (encoder/close! context)))
    (is (= :jdbc.chdb.json-each-row/closed
           (failure-type #(encoder/encode-rows! context []))))))

#?(:jolt
   (deftest invalid-backend-does-not-initialize-loader
     (let [loader (ns-resolve 'jdbc.chdb.json-each-row 'load-native-writer-factory!)]
       ;; Invalid backend names are rejected before any loading is attempted.
       (with-redefs-fn {loader (fn [] (throw (ex-info "unexpected loader" {})))}
         #(is (= :jdbc.chdb.json-each-row/invalid-options
                 (failure-type (fn [] (encoder/open-encoder
                                       {:json-backend :unknown})))))))))

#?(:jolt
   (defn- check-native-extensions! [writer-var]
     (doseq [parallelism [1 4] backend [:native-guarded :native-guarded-string-cache]]
       (let [loader (ns-resolve 'jdbc.chdb.json-each-row 'load-native-writer-factory!)
             calls (atom 0)
             callback (fn [value sink options stock]
                        (swap! calls inc)
                        ((first stock) value sink options))
             context (with-redefs-fn {loader (fn [& _] (fn [] callback))}
                       #(encoder/open-encoder {:parallelism parallelism
                                               :json-backend backend}))
             custom (reify json/JSONWriter
                      (-write [_ out _] (.append out "42")))
             error (ex-info "custom writer failure" {:canary :same})]
         (try
           (is (= backend (:json-backend (encoder/encoder-info context))))
           (is (true? (:source-only? (encoder/encoder-info context))))
           ;; An explicit backend wins over the caller binding in every worker.
           (with-bindings {writer-var (fn [& _] (throw (ex-info "wrong backend" {})))}
             (is (= "{\"n\":42}\n{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n"
                    (encoder/encode-text! context
                                          [{"n" custom} {"n" 1} {"n" 2} {"n" 3}]))))
           (is (= 4 @calls) "selected callback is reached once per row")
           (let [observed (try (encoder/encode-text! context
                                [{"n" (throwing-value error)}])
                               nil (catch Throwable e e))]
             (is (identical? error observed)))
           (is (= "{\"n\":1}\n" (encoder/encode-text! context [{"n" 1}])))
           (finally (encoder/close! context)))))))

#?(:jolt
   (defn- check-fresh-native-writers! []
     (doseq [parallelism [1 4] backend [:native-guarded :native-guarded-string-cache]]
       (let [loader (ns-resolve 'jdbc.chdb.json-each-row 'load-native-writer-factory!)
             created (atom 0) observed (atom [])
             factory (fn []
                       (let [id (swap! created inc)]
                         (fn [value sink options stock]
                           (swap! observed conj id)
                           ((first stock) value sink options))))
             context (with-redefs-fn {loader (fn [& _] factory)}
                       #(encoder/open-encoder {:parallelism parallelism
                                               :json-backend backend}))
             rows (mapv #(hash-map "ordinal" %) (range 8))
             expected (apply str (mapv #(str (json/write-str %) "\n") rows))]
         (try
           (is (zero? @created) "context retains the factory, not a cache")
           (dotimes [_ 2] (is (= expected (encoder/encode-text! context rows))))
           (is (= (* 2 parallelism) @created))
           (is (= (repeat (* 2 parallelism) (quot 8 parallelism))
                  (sort (vals (frequencies @observed))))
               "one serial writer per chunk, no writer reused across batches")
           (when (= 1 parallelism)
             (is (= expected (encoder/encode-limited-text!
                               context rows (alength (.getBytes expected "UTF-8")))))
             (is (= 3 @created) "bounded encoding obtains a fresh payload writer"))
           (finally (encoder/close! context)))))))

#?(:jolt nil
   :default
   (deftest native-backend-rejects-unsupported-host
     (doseq [backend [:native-guarded :native-guarded-string-cache]]
       (is (= :jdbc.chdb.json-each-row/native-unavailable
              (failure-type #(encoder/open-encoder {:json-backend backend})))))))

#?(:jolt
   (defn- check-string-cache-factory! []
     (let [loader (ns-resolve 'jdbc.chdb.json-each-row 'load-native-writer-factory!)
           selected (atom [])]
       (with-redefs-fn {loader (fn [name]
                                (swap! selected conj name)
                                (fn [] (fn [value out options stock]
                                         ((first stock) value out options))))}
         #(let [context (encoder/open-encoder {:json-backend :native-guarded-string-cache})]
            (try
              (is (= "[\"repeat\",\"repeat\"]\n"
                     (encoder/encode-text! context [["repeat" "repeat"]])))
              (is (= ['load-payload-string-caching-writer!] @selected))
              (finally (encoder/close! context))))))))

#?(:jolt
   (deftest native-writer-contract
     ;; CI also requires --qualified in a fresh process on the fork runtime.
     (if-let [writer (ns-resolve 'clojure.data.json '*experimental-native-writer*)]
       (do (check-native-extensions! writer)
           (check-fresh-native-writers!)
           (check-string-cache-factory!))
       (doseq [parallelism [1 4] backend [:native-guarded :native-guarded-string-cache]]
         (is (= :jdbc.chdb.json-each-row/native-unavailable
                (failure-type #(encoder/open-encoder {:parallelism parallelism
                                                      :json-backend backend}))))))))

#?(:jolt
   (deftest string-cache-missing-capability-fails-closed
     (let [factory (when (ns-resolve 'clojure.data.json '*experimental-native-writer*)
                     (require 'clojure.data.json.jolt-native)
                     (ns-resolve 'clojure.data.json.jolt-native 'load-payload-string-caching-writer!))]
       (letfn [(check! []
                 (let [error (try (encoder/open-encoder {:json-backend :native-guarded-string-cache})
                                  nil (catch Throwable error error))]
                   (is (= {:type :jdbc.chdb.json-each-row/native-unavailable} (ex-data error)))
                   (is (= "Native JSON encoding requires the qualified compiler-bearing Jolt runtime"
                          (ex-message error)))
                   (is (nil? (.getCause error)))))]
         (if factory
           (doseq [unavailable [nil (fn [] (throw (ex-info "secret loader detail" {:secret true})))]]
             (with-redefs-fn {factory unavailable} check!))
           ;; The optional factory need not exist in the default dependency.
           ;; Its actual absence must fail explicitly, not select key-only JSON.
           (check!))))))

#?(:jolt
   (deftest parallel-chunks-finish-out-of-order-but-emit-in-row-order
     (doseq [encode [encoder/encode-rows! encoder/encode-text!]]
       (let [context (encoder/open-encoder {:parallelism 4})
             earlier-entered (promise)
             release-earlier (promise)
             later-completed (promise)
             later-value (reify json/JSONWriter
                           (-write [_ out _]
                             (.append out "2")
                             (deliver later-completed :completed)))
             spawn-var (ns-resolve 'jdbc.chdb.json-each-row 'spawn-chunk)
             original @spawn-var
             calls (atom 0)]
         (with-redefs-fn
           {spawn-var (fn [chunk]
                        (if (= 1 (swap! calls inc))
                          (gated-worker chunk earlier-entered release-earlier)
                          (original chunk)))}
           (fn []
             (let [owned (start-encode encode context
                                       [{"n" true} {"n" later-value}
                                        {"n" 3} {"n" 4}])]
               (try
                 (is (= :entered (deref earlier-entered 5000 ::timeout)))
                 (is (= :completed (deref later-completed 5000 ::timeout)))
                 (is (= :pending (deref (:outcome owned) 0 :pending)))
                 (finally (deliver release-earlier :release)))
               (is (= "{\"n\":true}\n{\"n\":2}\n{\"n\":3}\n{\"n\":4}\n"
                      (result-text (:value (finish-thread! owned)))))
               (is (= :closed (encoder/close! context))))))))))

#?(:jolt
   (deftest parallel-error-waits-for-siblings
     (doseq [encode [encoder/encode-rows! encoder/encode-text!]]
       (let [context (encoder/open-encoder {:parallelism 4})
             error (ex-info "row failure" {:canary :original})
             entered (promise)
             release (promise)
             spawn-var (ns-resolve 'jdbc.chdb.json-each-row 'spawn-chunk)
             original @spawn-var
             calls (atom 0)]
         (with-redefs-fn
           {spawn-var (fn [chunk]
                        (if (= 2 (swap! calls inc))
                          (gated-worker chunk entered release)
                          (original chunk)))}
           (fn []
             (let [owned (start-encode
                          encode
                          context
                          [{"x" (throwing-value error)}
                           {"x" 1} {"x" 2} {"x" 3}])]
               (try
                 (is (= :entered (deref entered 5000 ::timeout)))
                 (is (= :pending (deref (:outcome owned) 0 :pending)))
                 (is (= :jdbc.chdb.json-each-row/busy
                        (failure-type #(encoder/encode-rows! context []))))
                 (finally (deliver release :release)))
               (is (identical? error (:error (finish-thread! owned))))
               (is (= :closed (encoder/close! context))))))))))

#?(:jolt
   (deftest interrupted-join-settles-before-release
     (doseq [encode [encoder/encode-rows! encoder/encode-text!]]
       (let [context (encoder/open-encoder {:parallelism 4})
             entered (promise)
             release (promise)
             spawn-var (ns-resolve 'jdbc.chdb.json-each-row 'spawn-chunk)
             original @spawn-var
             calls (atom 0)]
         (with-redefs-fn
           {spawn-var (fn [chunk]
                        (if (= 1 (swap! calls inc))
                          (gated-worker chunk entered release)
                          (original chunk)))}
           (fn []
             (let [owned (start-encode encode context [{"x" true}])]
               (try
                 (is (= :entered (deref entered 5000 ::timeout)))
                 (.interrupt (:thread owned))
                 (is (= :pending (encoder/close! context 0)))
                 (is (= :jdbc.chdb.json-each-row/closed
                        (failure-type #(encoder/encode-rows! context []))))
                 (finally (deliver release :release)))
               (is (instance? InterruptedException
                              (:error (finish-thread! owned))))
               (is (= :closed (encoder/close! context 1000))))))))))

#?(:jolt
   (deftest partial-spawn-failure-drains-started-child
     (doseq [encode [encoder/encode-rows! encoder/encode-text!]]
       (let [context (encoder/open-encoder {:parallelism 4})
             entered (promise)
             release (promise)
             error (ex-info "spawn failure" {:canary :spawn})
             spawn-var (ns-resolve 'jdbc.chdb.json-each-row 'spawn-chunk)
             original @spawn-var
             calls (atom 0)]
         (with-redefs-fn
           {spawn-var (fn [chunk]
                        (case (swap! calls inc)
                          1 (gated-worker chunk entered release)
                          2 (throw error)
                          (original chunk)))}
           (fn []
             (let [owned (start-encode
                          encode
                          context [{"x" true}
                                   {"x" 1} {"x" 2} {"x" 3}])]
               (try
                 (is (= :entered (deref entered 5000 ::timeout)))
                 (is (= :pending (deref (:outcome owned) 0 :pending)))
                 (is (= :jdbc.chdb.json-each-row/busy
                        (failure-type #(encoder/encode-rows! context []))))
                 (finally (deliver release :release)))
               (is (identical? error (:error (finish-thread! owned))))
               (is (= :closed (encoder/close! context))))))))))

(deftest bounded-output-checks-utf8-newlines-and-releases
  (let [context (encoder/open-encoder)
        rows [{"text" "😀é"} false nil]
        text (serial-payload rows)
        size (alength (.getBytes text "UTF-8"))]
    (try
      (is (= text (encoder/encode-limited-text! context rows size)))
      (is (= :jdbc.chdb.json-each-row/output-limit
             (failure-type #(encoder/encode-limited-text! context rows (dec size)))))
      (is (= "" (encoder/encode-limited-text! context nil 0)))
      (is (= :jdbc.chdb.json-each-row/invalid-limit
             (failure-type #(encoder/encode-limited-text! context [] -1))))
      (is (= :jdbc.chdb.json-each-row/invalid-rows
             (failure-type #(encoder/encode-limited-text! context {} 10))))
      (is (= "true\n" (encoder/encode-limited-text! context [true] 5)))
      (finally (encoder/close! context)))))

(deftest prefixed-output-keeps-the-payload-budget-and-falsey-rows
  (doseq [encode [encoder/encode-limited-prefixed-text!
                  encoder/encode-limited-prefixed-statement!]]
    (let [context (encoder/open-encoder)
        prefix "INSERT β😀 FORMAT JSONEachRow\n"
        rows [false nil {"text" "😀é"}]
        payload (serial-payload rows)
        size (alength (.getBytes payload "UTF-8"))]
    (try
      (is (= (str prefix payload)
             (encode context prefix rows size)))
      (is (= :jdbc.chdb.json-each-row/output-limit
             (failure-type #(encode context prefix rows (dec size)))))
      (is (= prefix (encode context prefix nil 0)))
      (is (= payload (encode context "" rows size)))
      (is (= :jdbc.chdb.json-each-row/invalid-prefix
             (failure-type #(encode context nil [] 0))))
      (is (= :jdbc.chdb.json-each-row/invalid-limit
             (failure-type #(encode context prefix [] -1))))
      (is (= (str prefix "true\n")
             (encode context prefix [true] 5)))
      (finally (is (= :closed (encoder/close! context))))))))

#?(:bb nil :default
   (deftest bounded-output-does-not-run-later-serializers
     (let [context (encoder/open-encoder)
           calls (atom [])
           value (fn [index]
                   (reify json/JSONWriter
                     (-write [_ out _]
                       (swap! calls conj index)
                       (.append out "true"))))]
       (try
         (is (= :jdbc.chdb.json-each-row/output-limit
                (failure-type #(encoder/encode-limited-text!
                                 context [(value 1) (value 2) (value 3)] 5))))
         (is (= [1 2] @calls))
         (is (= "false\n" (encoder/encode-limited-text! context [false] 6)))
         (finally (encoder/close! context))))))

(defn -main [& _]
  (let [result (run-tests 'jdbc.chdb-json-each-row-test)]
    (when (pos? (+ (:fail result) (:error result)))
      (System/exit 1))))
