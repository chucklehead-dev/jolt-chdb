#!/usr/bin/env bash
# Force a structurally valid but byte-wrong encoder in a private resource root.
# This exercises the real selector without replacing its verdict.
set -euo pipefail
out=${1:?new absolute directory}
[[ $out == /* ]] || exit 64
mkdir "$out"
mkdir -p "$out/resources/jdbc/chdb"
export JOLT_CACHE_DIR=$out/cache
resource=$out/resources/jdbc/chdb/wal_chunks.ss
cat >"$resource" <<'SCM'
(lambda (s) (jolt-vector 1 (jolt-vector (jolt-vector (make-jolt-array (bytevector 42) 'byte) 1))))
SCM
sha256sum "$0" "$JOLT_BIN" "$resource" deps.edn src/jdbc/chdb/durable/wal* >"$out/manifest"
paths=$("$JOLT_BIN" -Srepro -A:durable-wal-chunks-test -Spath)
timeout 120 "$JOLT_BIN" -Srepro -Scp "$out/resources:$paths" -e '
(require (quote [jdbc.chdb.durable.wal :as wal])
         (quote [jdbc.chdb.durable.wal-chunks :as chunks]))
(let [[n segments] (chunks/encode "corrupt-control")
      [data used] (first segments)]
  (assert (= [1 1 42] [n used (aget data 0)])))
(assert (false? (wal/native-prepared-enabled?)))
(doseq [sql ["SELECT 1" (.repeat "β😀\n/" 16384)]]
  (let [actual (wal/prepared-line sql) expected (wal/portable-line-bytes sql)]
    (assert (not (map? actual)))
    (assert (java.util.Arrays/equals expected actual))))
(println :fallback-confirmed)' >"$out/fallback.log" 2>&1
grep -Fx ':fallback-confirmed' "$out/fallback.log"
sha256sum --quiet -c "$out/manifest"
