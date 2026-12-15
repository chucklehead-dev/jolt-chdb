(ns jdbc.chdb-abi-test
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [jdbc.chdb.abi :as abi]
            [jdbc.chdb.native :as native]
            [jolt.ffi :as ffi]))

(def failures (atom 0))

(defn- check [label expected actual]
  (if (= expected actual)
    (println "  ok  " label)
    (do
      (swap! failures inc)
      (println "  FAIL" label "- expected" (pr-str expected)
               "got" (pr-str actual)))))

(defn- rejected-data [value]
  (try
    (abi/validate-descriptor! value)
    nil
    (catch Throwable error (ex-data error))))

(defn- rejected [f]
  (try (f) nil (catch Throwable error error)))

(def expected-source
  {:repository "https://github.com/chdb-io/chdb-core.git"
   :release "v26.7.3"
   :commit "7d84d719da07184f6a49405a11b112f16925af72"
   :header "programs/local/chdb.h"
   :c-oracle "examples/chdbDurableAbiTest.c"
   :python-oracle "tests/test_durable_backup_restore_classify.py"})

(def expected-durable-functions
  {:backup-database-n
   {:symbol "chdb_backup_database_n"
    :args [:pointer :pointer :size_t :pointer :size_t :pointer :size_t]
    :return :pointer :blocking? true :contracts [:durable-v1]}
   :classify-query-n
   {:symbol "chdb_classify_query_n"
    :args [:pointer :pointer :size_t :pointer :size_t :pointer]
    :return :int :contracts [:durable-v1]}
   :close-conn
   {:symbol "chdb_close_conn" :args [:pointer] :return :void
    :blocking? true :contracts [:driver :durable-v1]}
   :connect
   {:symbol "chdb_connect" :args [:int :pointer] :return :pointer
    :blocking? true :contracts [:driver :durable-v1]}
   :destroy-query-result
   {:symbol "chdb_destroy_query_result" :args [:pointer] :return :void
    :blocking? true :contracts [:driver :durable-v1]}
   :restore-database-n
   {:symbol "chdb_restore_database_n"
    :args [:pointer :pointer :size_t :pointer :size_t]
    :return :pointer :blocking? true :contracts [:durable-v1]}
   :result-error
   {:symbol "chdb_result_error" :args [:pointer] :return :string
    :contracts [:driver :durable-v1]}
   :version
   {:symbol "chdb_version" :args [] :return :string
    :contracts [:driver :durable-v1]}})

(def expected-result-statistics-functions
  {:result-elapsed
   {:symbol "chdb_result_elapsed" :args [:pointer] :return :double
    :contracts [:driver]}
   :result-rows-read
   {:symbol "chdb_result_rows_read" :args [:pointer] :return :uint64
    :contracts [:driver]}
   :result-bytes-read
   {:symbol "chdb_result_bytes_read" :args [:pointer] :return :uint64
    :contracts [:driver]}
   :result-storage-rows-read
   {:symbol "chdb_result_storage_rows_read" :args [:pointer] :return :uint64
    :contracts [:driver]}
   :result-storage-bytes-read
   {:symbol "chdb_result_storage_bytes_read" :args [:pointer] :return :uint64
    :contracts [:driver]}
   :result-rows-written
   {:symbol "chdb_result_rows_written" :args [:pointer] :return :uint64
    :contracts [:driver]}
   :result-bytes-written
   {:symbol "chdb_result_bytes_written" :args [:pointer] :return :uint64
    :contracts [:driver]}})

(def smoke-function-ids
  [:version :connect :close-conn :query-with-params-n
   :destroy-query-result :result-buffer :result-length :result-error])

(defn- read-edn [path]
  (-> path io/file slurp edn/read-string))

(defn- hosted-jdk-pin-matches?
  [pins workflow]
  (let [{:keys [corretto-version setup-java-cache-version url sha256]}
        (get-in pins [:jvm :hosted-linux-x64-archive])]
    (every? #(str/includes? workflow %)
            [corretto-version setup-java-cache-version url sha256
             "distribution: jdkfile"
             "architecture: x64"])))

(defn- hosted-bb-pin-matches?
  [pins workflow]
  (let [{:keys [linkage url sha256]}
        (get-in pins [:babashka :hosted-linux-x64-archive])]
    (and (= :dynamic linkage)
         (every? #(str/includes? workflow %) [url sha256])
         (not (str/includes? workflow "-linux-amd64-static.tar.gz"))
         (not (re-find #"(?m)^\s+bb:" workflow)))))

(def ^:private hosted-jolt-action-use-pattern
  #"^[ \t]*(?:-[ \t]+)?uses[ \t]*:[ \t]*(?:\./\.github/actions/install-jolt-aspects|'\./\.github/actions/install-jolt-aspects'|\"\./\.github/actions/install-jolt-aspects\")(?:[ \t]+#.*)?[ \t]*$")

(def ^:private yaml-run-block-header-pattern
  #"^[ ]*(?:-[ \t]+)?run[ \t]*:[ \t]*[|>][1-9+-]{0,2}(?:[ \t]+#.*)?[ \t]*$")

(def ^:private cache-action-ref
  "actions/cache@0057852bfaa89a56745cba8c7296529d2fc39830")

(def ^:private cache-action-mapping-comment
  "# actions/cache@v4.3.0 -> 0057852bfaa89a56745cba8c7296529d2fc39830")

(def ^:private cache-action-use-pattern
  #"^[ \t]*uses:[ \t]*(actions/cache@[0-9a-f]{40})[ \t]*(?:#.*)?[ \t]*$")

(def ^:private expected-hosted-jolt-workflow-paths
  #{".github/workflows/tests.yml"
    ".github/workflows/durable-native.yml"
    ".github/workflows/durable-s3.yml"
    ".github/workflows/durable-python-fixture.yml"
    ".github/workflows/durable-aws.yml"
    ".github/workflows/durable-head-quint.yml"})

(defn- workflow-documents []
  (->> (.listFiles (io/file ".github/workflows"))
       (filter #(.isFile %))
       (filter #(re-find #"\.ya?ml$" (.getName %)))
       (mapv (fn [file] [(.getPath file) (slurp file)]))))

(defn- action-cache-use-mappings [action]
  (->> (partition 2 1 (str/split-lines action))
       (keep (fn [[comment use]]
               (when-let [[_ ref] (re-matches cache-action-use-pattern use)]
                 {:comment (str/trim comment) :ref ref})))
       vec))

(defn- pinned-cache-action-uses? [action]
  (= [{:comment cache-action-mapping-comment :ref cache-action-ref}
      {:comment cache-action-mapping-comment :ref cache-action-ref}]
     (action-cache-use-mappings action)))

(defn- yaml-space-indent [line]
  (count (take-while #(= \space %) line)))

(defn- workflow-uses-hosted-jolt-action? [workflow]
  ;; This deliberately recognizes only the scalar forms accepted for a
  ;; GitHub Actions step. Block scalar bodies are opaque YAML text, not steps.
  (loop [lines (str/split-lines workflow)
         run-block-indent nil]
    (if-let [line (first lines)]
      (let [indent (yaml-space-indent line)]
        (cond
          (and run-block-indent
               (or (str/blank? line) (> indent run-block-indent)))
          (recur (rest lines) run-block-indent)

          run-block-indent
          (recur lines nil)

          (re-matches yaml-run-block-header-pattern line)
          (recur (rest lines) indent)

          (re-matches hosted-jolt-action-use-pattern line)
          true

          :else
          (recur (rest lines) nil)))
      false)))

(defn- discover-hosted-jolt-workflows [documents]
  (->> documents
       (filter #(workflow-uses-hosted-jolt-action? (second %)))
       (sort-by first)
       vec))

(defn- yaml-child-lines [lines]
  ;; Narrow, fail-closed parser for this action/workflow's two-space layout.
  ;; Do not admit a value merely because it occurs elsewhere in the document.
  (take-while #(or (str/blank? %) (> (yaml-space-indent %) 2)) lines))

(defn- action-default-input? [action input expected]
  (let [inputs (->> (str/split-lines action)
                    (drop-while #(not= "inputs:" %)) rest
                    (take-while #(or (str/blank? %) (pos? (yaml-space-indent %)))))
        field (drop-while #(not= (str "  " input ":") %) inputs)]
    (boolean
     (and (seq field)
          (some #(= (str "default: " expected) (str/trim %))
                (yaml-child-lines (rest field)))))))

(defn- parameterized-action-links? [action]
  (and
   (= 2 (count (filter #(= "ACTION_JOLT_SOURCE_SHA: ${{ inputs.source-sha }}" (str/trim %))
                       (str/split-lines action))))
   (= 2 (count (filter #(= "ACTION_JOLT_VERSION: ${{ inputs.version }}" (str/trim %))
                       (str/split-lines action))))
   (every? #(str/includes? action %)
           ["path: ${{ runner.tool_cache }}/jolt-aspects/${{ inputs.source-sha }}"
            "key: jolt-aspects-${{ runner.os }}-${{ runner.arch }}-${{ inputs.source-sha }}"
            "fetch --depth 1 origin \"$ACTION_JOLT_SOURCE_SHA\""
            "test \"$(git -C \"$source_dir\" rev-parse HEAD)\" = \"$ACTION_JOLT_SOURCE_SHA\""
            "JOLT_VERSION=\"$ACTION_JOLT_VERSION\""
            "test \"$actual_version\" = \"jolt $ACTION_JOLT_VERSION\""
            "install_dir=\"$RUNNER_TOOL_CACHE/jolt-aspects/$ACTION_JOLT_SOURCE_SHA\""
            "echo \"source-sha=$ACTION_JOLT_SOURCE_SHA\" >> \"$GITHUB_OUTPUT\""])))

(defn- native-wal-job-pin-matches? [pins workflow]
  (let [{:keys [line commit version job cache-namespace]}
        (get-in pins [:jolt :native-wal-chunks-compiler])
        body-lines (->> (str/split-lines workflow)
                        (drop-while #(not= (str "  " job ":") %)) rest
                        yaml-child-lines)
        body (str/join "\n" body-lines)]
    (and (= "integration/aspects" line)
         (every? string? [commit version job cache-namespace])
         (re-matches #"[0-9a-f]{40}" commit)
         (workflow-uses-hosted-jolt-action? body)
         (every? #(str/includes? body %)
                 [(str "source-sha: " commit) (str "version: v" version)
                  cache-namespace "JOLT_CHDB_REQUIRE_WAL_CHUNKS: 'true'"
                  "jolt -Srepro -M:durable-wal-chunks-test"
                  "bash scripts/qualify-durable-native.sh"]))))

(defn- hosted-jolt-pin-matches?
  [pins action workflows]
  (let [{:keys [line commit version]} (get-in pins [:jolt :compiler])
        cache-namespace (str "v0.8.6-aspects-" (subs commit 0 8))
        workflow-guards
        ["id: pinned-jolt"
         (str "PINNED_JOLT_SOURCE_SHA: " commit)
         (str "PINNED_JOLT_VERSION: jolt v" version)
         "steps.pinned-jolt.outputs.source-sha"
         "steps.pinned-jolt.outputs.version"
         "$(jolt --version)"
         cache-namespace]]
    (and (= "integration/aspects" line)
         (every? string? [commit version])
         (action-default-input? action "source-sha" commit)
         (action-default-input? action "version" (str "v" version))
         (parameterized-action-links? action)
         (every? (fn [workflow]
                   (and (workflow-uses-hosted-jolt-action? workflow)
                        (every? #(str/includes? workflow %) workflow-guards)))
                 workflows))))

(defn- allocated-bytes! [allocated value]
  (let [bytes (.getBytes (str value) "UTF-8")
        pointer (ffi/alloc (max 1 (alength bytes)))]
    (swap! allocated conj pointer)
    (when (pos? (alength bytes))
      (ffi/write-array pointer bytes))
    {:pointer pointer :length (alength bytes)}))

(defn- pointer-array! [allocated pointer]
  (let [array (ffi/alloc (ffi/sizeof :pointer))]
    (swap! allocated conj array)
    (ffi/write array :pointer pointer 0)
    array))

(defn- length-array! [allocated length]
  (let [array (ffi/alloc (ffi/sizeof :size_t))]
    (swap! allocated conj array)
    (ffi/write array :size_t length 0)
    array))

(defn- run-owned! [f]
  (let [outcome (promise)
        thread (Thread.
                (fn []
                  (deliver outcome
                           (try {:value (f)}
                                (catch Throwable error {:error error})))))]
    (.setName thread "jolt-chdb-jolt-ffi-smoke")
    (.start thread)
    (.join thread)
    (let [{:keys [value error]} @outcome]
      (if error (throw error) value))))

(defn- run-jolt-native-smoke []
  (run-owned!
   (fn []
     (native/ensure-loaded!)
     (let [native-version (native/chdb-version)
           capabilities
           (mapv (fn [{:keys [function symbol]}]
                   {:function function
                    :symbol symbol
                    :available? (boolean (ffi/find-symbol symbol))})
                 (abi/binding-specs smoke-function-ids))]
       (when-not (every? :available? capabilities)
         (throw (ex-info "selected libchdb lacks a required smoke symbol"
                         {:capabilities capabilities})))
       (let [handle (native/open! ":memory:")
             destroyed (atom 0)
             closed (atom 0)
             copied (atom nil)]
         (try
           (native/with-live-handle
            handle
            (fn [connection]
              (let [allocated (atom [])]
                (try
                  (let [query (allocated-bytes! allocated "SELECT {p1:UInt64}")
                      format (allocated-bytes! allocated "CSV")
                      name (allocated-bytes! allocated "p1")
                      value (allocated-bytes! allocated "42")
                      names (pointer-array! allocated (:pointer name))
                      name-lengths (length-array! allocated (:length name))
                      values (pointer-array! allocated (:pointer value))
                      value-lengths (length-array! allocated (:length value))
                      result
                      (native/chdb-query-with-params-n
                       connection
                       (:pointer query) (:length query)
                       (:pointer format) (:length format)
                       names name-lengths values value-lengths 1)]
                    (when (ffi/null? result)
                      (throw (ex-info "chDB returned a null query result" {})))
                    (try
                      (when-let [message (native/chdb-result-error result)]
                        (throw (ex-info (str "chDB query failed: " message) {})))
                      (let [length (native/chdb-result-length result)]
                        (reset! copied
                                (vec (ffi/read-array
                                      (native/chdb-result-buffer result) length))))
                      (finally
                        (native/chdb-destroy-query-result result)
                        (swap! destroyed inc))))
                  (finally
                    (doseq [pointer (reverse @allocated)]
                      (ffi/free pointer)))))))
           (finally
             (native/close! handle)
             (swap! closed inc)))
         ;; No native pointer or arena crosses the positive thread join.
         {:native-version native-version
          :capabilities capabilities
          :bytes @copied
          :destroyed @destroyed
          :closed @closed})))))

(defn- run-descriptor-checks []
  (println "chDB versioned ABI descriptor")
  (let [descriptor (abi/descriptor)
        pins (read-edn "resources/jdbc/chdb/ffi-compatibility.edn")
        deps (read-edn "deps.edn")
        workflow (slurp ".github/workflows/tests.yml")
        jolt-action (slurp ".github/actions/install-jolt-aspects/action.yml")
        all-workflow-documents (workflow-documents)
        jolt-workflow-documents
        (discover-hosted-jolt-workflows all-workflow-documents)
        jolt-workflow-paths (mapv first jolt-workflow-documents)
        jolt-workflows (mapv second jolt-workflow-documents)
        alternate-consumers
        [[".github/workflows/synthetic-unquoted.yml"
          "steps:\n  - uses :   ./.github/actions/install-jolt-aspects\n"]
         [".github/workflows/synthetic-single.yaml"
          "steps:\n  -   uses: './.github/actions/install-jolt-aspects' # pin\n"]
         [".github/workflows/synthetic-double.yml"
          "steps:\n    - uses:\t\"./.github/actions/install-jolt-aspects\"\n"]]
        rejected-consumers
        [[".github/workflows/synthetic-glued-dash.yml"
          "steps:\n  -uses: ./.github/actions/install-jolt-aspects\n"]
         [".github/workflows/synthetic-glued-comment.yml"
          "steps:\n  - uses: ./.github/actions/install-jolt-aspects#not-a-comment\n"]
         [".github/workflows/synthetic-run-literal.yml"
          "steps:\n  - run: |\n      uses: ./.github/actions/install-jolt-aspects\n"]
         [".github/workflows/synthetic-run-folded.yaml"
          "steps:\n  - run: >\n      uses: './.github/actions/install-jolt-aspects'\n"]]
        active-jolt-pin-text
        (str/join "\n" (concat [jolt-action
                                  (slurp "resources/jdbc/chdb/ffi-compatibility.edn")
                                  (slurp "test/jdbc/chdb_durable_throughput_test.clj")]
                                 jolt-workflows))
        durable-runtime-docs
        [(slurp "README.md") (slurp "docs/durable-open.md")]
        ffi-path (get-in pins [:jvm :ffi-dependency :deps-path])
        platform (select-keys (native/platform) [:os :arch])]
    (check "descriptor validates as schema 1" descriptor
           (abi/validate-descriptor! descriptor))
    (check "provenance names the exact upstream header and oracle commit"
           expected-source (abi/source-provenance))
    (check "Durable signatures independently match the pinned chdb.h oracle"
           expected-durable-functions (abi/contract-functions :durable-v1))
    (check "result statistics signatures match the pinned chdb.h oracle"
           expected-result-statistics-functions
           (select-keys (abi/contract-functions :driver)
                        (keys expected-result-statistics-functions)))
    (check "Durable contract is explicitly V1 at the supported native release"
           {:version 1 :minimum-native-version "26.7.3"}
           (abi/contract-spec :durable-v1))
    (check "query class enum preserves fail-closed ordering"
           {:read-only 0 :mutating 1 :mutating-global 2 :control 3 :unknown 4}
           (get-in descriptor [:enums :query-class]))
    (check "analysis flags independently match the pinned chdb.h bits"
           {:has-secrets 1 :writes-only-target-database 2
            :changes-database-lifecycle 4}
           (get-in descriptor [:enums :query-analysis-flag]))
    (check "query analysis struct is exactly four uint32 fields / 16 bytes"
           {:kind :struct :size 16
            :fields [[:struct-size :uint32]
                     [:statement-count :uint32]
                     [:flags :uint32]
                     [:query-class :uint32]]}
           (get-in descriptor [:types :query-analysis-v1]))
    (check "compiled Jolt query-analysis layout is 16 bytes"
           16 (ffi/layout-size native/query-analysis-layout))
    (check "ordered binding generation is derived from the canonical descriptor"
           smoke-function-ids
           (mapv :function (abi/binding-specs smoke-function-ids)))
    (check "compatibility Jolt version agrees with deps.edn"
           (:jolt/min-version deps) (get-in pins [:jolt :version]))
    (check "crypto provider uses upstream with Intel Homebrew OpenSSL support"
           {:git/url "https://github.com/jolt-lang/crypto.git"
            :git/sha "3eee8b0578e7643070919e7c4ed65f817c91fb12"}
           (get-in deps [:deps 'jolt-lang/jolt-crypto]))
    (check "hosted Jolt compiler agrees with the compatibility manifest"
           true (hosted-jolt-pin-matches? pins jolt-action jolt-workflows))
    (check "composite action maps exactly two cache v4.3.0 uses to its immutable pin"
           [{:comment cache-action-mapping-comment :ref cache-action-ref}
            {:comment cache-action-mapping-comment :ref cache-action-ref}]
           (action-cache-use-mappings jolt-action))
    (check "one cache action revision drift turns the guard red"
           false
           (pinned-cache-action-uses?
            (str/replace-first jolt-action
                               cache-action-ref
                               (str "actions/cache@"
                                    (apply str (repeat 40 "0"))))))
    (check "discovered hosted compiler consumers are exactly the guarded set"
           expected-hosted-jolt-workflow-paths (set jolt-workflow-paths))
    (check "discovery accepts valid quoted and spaced YAML uses scalars"
           (set (map first alternate-consumers))
           (set (map first
                     (discover-hosted-jolt-workflows alternate-consumers))))
    (check "discovery rejects glued tokens and run-block scalar text"
           [] (discover-hosted-jolt-workflows rejected-consumers))
    (check "active hosted pins contain no obsolete compiler revision"
           false (str/includes? active-jolt-pin-text (str "fd216" "943")))
    (check "active hosted pins require the strict-decoder compiler banner"
           true (and (action-default-input? jolt-action "version" "v0.8.6-37-g57e591d4")
                     (every? #(str/includes? % "jolt v0.8.6-37-g57e591d4") jolt-workflows)))
    (check "strict native WAL lane has its separately recorded immutable compiler"
           true (native-wal-job-pin-matches? pins workflow))
    (check "native WAL override source drift turns its guard red"
           false (native-wal-job-pin-matches?
                  pins (str/replace workflow
                                    (get-in pins [:jolt :native-wal-chunks-compiler :commit])
                                    (apply str (repeat 40 "0")))))
    (check "native WAL override version drift turns its guard red"
           false (native-wal-job-pin-matches?
                  pins (str/replace workflow "version: v0.8.6-aspects-ga6c6aeb8"
                                    "version: v0.8.6-aspects-g00000000")))
    (check "native WAL capability requirement cannot silently disappear"
           false (native-wal-job-pin-matches?
                  pins (str/replace workflow "JOLT_CHDB_REQUIRE_WAL_CHUNKS: 'true'"
                                    "JOLT_CHDB_REQUIRE_WAL_CHUNKS: 'false'")))
    (check "native WAL cache-namespace drift turns its guard red"
           false (native-wal-job-pin-matches?
                  pins (str/replace workflow "wal-chunks-a6c6aeb8" "wal-chunks-stale")))
    (check "native WAL phase command cannot silently disappear"
           false (native-wal-job-pin-matches?
                  pins (str/replace workflow "bash scripts/qualify-durable-native.sh"
                                    "echo native-unqualified")))
    (check "action default source drift turns the guard red"
           false (hosted-jolt-pin-matches?
                  pins (str/replace jolt-action
                                    (str "default: " (get-in pins [:jolt :compiler :commit]))
                                    (str "default: " (apply str (repeat 40 "0"))))
                  jolt-workflows))
    (check "action default version drift turns the guard red"
           false (hosted-jolt-pin-matches?
                  pins (str/replace jolt-action "default: v0.8.6-37-g57e591d4"
                                    "default: v0.8.6-0-g00000000") jolt-workflows))
    (check "broken action input binding turns the guard red"
           false (parameterized-action-links?
                  (str/replace-first jolt-action
                                     "ACTION_JOLT_SOURCE_SHA: ${{ inputs.source-sha }}"
                                     "ACTION_JOLT_SOURCE_SHA: ${{ inputs.version }}")))
    (check "broken action runtime version check turns the guard red"
           false (parameterized-action-links?
                  (str/replace jolt-action
                               "test \"$actual_version\" = \"jolt $ACTION_JOLT_VERSION\""
                               "test \"$actual_version\" = \"jolt stale\"")))
    (check "user docs distinguish the Durable compiler from the base floor"
           true
           (every? #(and (str/includes? % "57e591d4")
                         (str/includes? % "PR #957")
                         (str/includes? % "base driver"))
                   durable-runtime-docs))
    (check "one workflow source-revision drift turns the guard red"
           false
           (hosted-jolt-pin-matches?
            pins jolt-action
            (update jolt-workflows 3
                    str/replace
                    (get-in pins [:jolt :compiler :commit])
                    (apply str (repeat 40 "0")))))
    (check "one workflow cache-namespace drift turns the guard red"
           false
           (hosted-jolt-pin-matches?
            pins jolt-action
            (update jolt-workflows 1
                    str/replace
                    "v0.8.6-aspects-57e591d4"
                    "v0.8.6-aspects-stale")))
    (check "a newly discovered unguarded consumer turns the path-set guard red"
           false
           (= expected-hosted-jolt-workflow-paths
              (set (map first
                        (discover-hosted-jolt-workflows
                         (conj all-workflow-documents
                               (first alternate-consumers)))))))
    (check "hosted Jolt commit drift turns the guard red"
           false
           (hosted-jolt-pin-matches?
            (assoc-in pins [:jolt :compiler :commit]
                      (apply str (repeat 40 "0")))
            jolt-action jolt-workflows))
    (check "hosted Jolt version drift turns the guard red"
           false
           (hosted-jolt-pin-matches?
            (assoc-in pins [:jolt :compiler :version] "0.8.6-0-g00000000")
            jolt-action jolt-workflows))
    (check "JVM FFI revision agrees with the selected deps.edn alias"
           (get-in deps ffi-path)
           (get-in pins [:jvm :ffi-dependency :commit]))
    (check "hosted BB uses the manifest-pinned dynamic artifact"
           true (hosted-bb-pin-matches? pins workflow))
    (check "a static hosted BB selection turns the guard red"
           false
           (hosted-bb-pin-matches?
            (assoc-in pins [:babashka :hosted-linux-x64-archive :linkage]
                      :static)
            workflow))
    (check "hosted exact-JDK archive agrees with the compatibility manifest"
           true (hosted-jdk-pin-matches? pins workflow))
    (check "hosted JDK checksum drift turns the guard red"
           false
           (hosted-jdk-pin-matches?
            (assoc-in pins [:jvm :hosted-linux-x64-archive :sha256]
                      (apply str (repeat 64 "0")))
            workflow))
    (check "hosted JDK archive-version drift turns the guard red"
           false
           (hosted-jdk-pin-matches?
            (assoc-in pins
                      [:jvm :hosted-linux-x64-archive :corretto-version]
                      "25.0.2.10.0")
            workflow))
    (check "compatibility native version agrees with the production selector"
           native/version (get-in pins [:native :version]))
    (check "all pinned chDB release archives use the packaged libchdb.so name"
           ["libchdb.so" "libchdb.so"]
           (mapv native/library-name [:linux :darwin]))
    (check "absolute archive aliases use the native canonical path identity"
           (native/canonical-storage-path "/tmp/../tmp/archive.tar.gz")
           (native/canonical-archive-path "/tmp/../tmp/archive.tar.gz"))
    (check "relative archive paths remain relative for native rejection"
           "archive.tar.gz" (native/canonical-archive-path "archive.tar.gz"))
    (check "compatibility archive digest agrees with the production selector"
           (get-in native/assets [[(:os platform) (:arch platform)] :sha256])
           (get-in pins [:native :archive-sha256
                         [(:os platform) (:arch platform)]]))
    (check "the running native platform is explicitly qualified"
           true
           (boolean (some #{platform}
                          (get-in pins [:native :qualified-platforms]))))

    ;; Each mutant changes a different contract dimension. A validator that
    ;; merely parses EDN, or a test that never reaches it, would let these pass.
    (doseq [[label mutant]
            [["schema mutant is rejected" (assoc descriptor :schema 2)]
             ["contract-version mutant is rejected"
              (assoc-in descriptor [:contracts :durable-v1 :version] 2)]
             ["layout-size mutant is rejected"
              (assoc-in descriptor [:types :query-analysis-v1 :size] 12)]
             ["unknown scalar signature mutant is rejected"
              (assoc-in descriptor [:functions :classify-query-n :args 2]
                        :unsigned-long-ish)]
             ["enum-value mutant is rejected"
              (assoc-in descriptor [:enums :query-class :unknown] 3)]
             ["flag-bit mutant is rejected"
              (assoc-in descriptor
                        [:enums :query-analysis-flag :has-secrets] 2)]
             ["duplicate-symbol mutant is rejected"
              (assoc-in descriptor [:functions :restore-database-n :symbol]
                        "chdb_backup_database_n")]]]
      (check label ::abi/invalid-descriptor (:type (rejected-data mutant))))))

(defn- run-stock-library-checks []
  (println "stable libchdb capability negotiation")
  (check "raw Durable symbols are not callable through the public namespace"
         {}
         (select-keys
          (ns-publics 'jdbc.chdb.native)
          '[chdb-backup-database-n chdb-restore-database-n
            chdb-classify-query-n]))
  (let [driver (native/contract-capability :driver)
        durable (native/durable-capability)]
    (check "stable driver contract is present on the production library"
           :supported (:status driver))
    (check "positive control crosses real chdb_version"
           native/version (:native-version driver))
    (check "every stable driver symbol was actually resolved"
           true (every? :available? (vals (:symbols driver))))
    (check "production libchdb provides Durable V1"
           :supported (:status durable))
    (check "supported Durable result has no failure type"
           nil (:type durable))
    (check "supported Durable result has no missing symbols"
           nil (:missing durable))
    (check "Durable result retains its actual native version"
           native/version (:native-version durable)))

  (with-redefs [ffi/find-symbol (fn [symbol] (when-not (= "chdb_shutdown" symbol) 1))]
    (check "driver rejects missing terminal cleanup even at the version floor"
           [:shutdown] (:missing (native/contract-capability :driver))))

  (with-redefs [native/chdb-version (fn [] "26.7.2")
                ffi/find-symbol (fn [_] 1)]
    (let [driver (native/contract-capability :driver)
          durable (native/durable-capability)]
      (check "old driver floor is rejected despite complete symbols"
             [:unsupported ::native/unsupported-version "26.7.3"]
             [(:status driver) (:type driver) (:minimum-native-version driver)])
      (check "old Durable floor is rejected despite complete symbols"
             [:unsupported ::native/unsupported-version "26.7.3"]
             [(:status durable) (:type durable)
              (:minimum-native-version durable)])
      (let [driver-support-var (ns-resolve 'jdbc.chdb.native 'driver-support)
            calls (atom [])
            before (native/active-storage)
            error
            (with-redefs-fn
              {driver-support-var (delay driver)
               #'native/chdb-set-signal-handlers-enabled
               (fn [_] (swap! calls conj :signal-configured))
               #'native/chdb-connect
               (fn [& _] (swap! calls conj :connected) ffi/null)}
              #(rejected (fn [] (native/open! ":memory:"))))]
        (check "old native floor fails with its typed version category"
               ::native/unsupported-version (:type (ex-data error)))
        (check "old native floor remains a JDBC connection error"
               true (:jdbc/sql-error (ex-data error)))
        (check "old native floor fails before signal, connection, or path effects"
               [[] before] [@calls (native/active-storage)]))))

  (with-redefs [ffi/find-symbol (fn [_] 1)]
    (let [capability (native/durable-capability)]
      (check "all-symbol positive control reports supported"
             :supported (:status capability))
      (check "supported result has no failure type" nil (:type capability))
      (check "supported result has no missing functions" nil (:missing capability))))

  (let [missing-symbol "chdb_classify_query_n"]
    (with-redefs [ffi/find-symbol (fn [symbol]
                                   (when-not (= missing-symbol symbol) 1))]
      (let [capability (native/durable-capability)]
        (check "single-symbol mutant makes capability red" :unsupported
               (:status capability))
        (check "single-symbol mutant is localized"
               [:classify-query-n] (:missing capability))))))

(defn- run-jolt-smoke-checks []
  (println "Jolt descriptor-driven owned-thread ABI smoke")
  (let [result (run-jolt-native-smoke)]
    (check "positive control crosses real chdb_version"
           "26.7.3" (:native-version result))
    (check "parameterized SELECT 42 is copied exactly before destruction"
           [52 50 10] (:bytes result))
    (check "query result is destroyed exactly once" 1 (:destroyed result))
    (check "connection owner is closed exactly once" 1 (:closed result))
    (check "only descriptor-selected capabilities are exercised"
           smoke-function-ids (mapv :function (:capabilities result)))
    (check "every descriptor-selected symbol is available"
           true (every? :available? (:capabilities result)))
    (check "no native owner, result, buffer, or arena escapes the worker"
           #{:native-version :capabilities :bytes :destroyed :closed}
           (set (keys result)))))

(defn -main [& _]
  (reset! failures 0)
  (run-descriptor-checks)
  (run-stock-library-checks)
  (run-jolt-smoke-checks)
  (if (zero? @failures)
    (println "all ABI checks passed")
    (throw (ex-info (str @failures " ABI checks failed")
                    {:failures @failures}))))
