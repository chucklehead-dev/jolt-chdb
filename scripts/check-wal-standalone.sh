#!/usr/bin/env bash
# Run under the workspace Chez wrapper. The stock 0.8.35 CLI needs build
# behind -A directly. Fail if user deps would change the resolved paths.
set -euo pipefail
out=${1:?new absolute evidence directory}
mode=${2:?release or dev}
[[ $out == /* ]] || exit 64
mkdir "$out"
mkdir "$out"/{build,moved,tmp,store}
export TMPDIR=$out/tmp JOLT_CACHE_DIR=$out/cache
args=(-A:durable-wal-chunks-test)
case $mode in
  release) main=jdbc.chdb-wal-landing; flags=(); args=(-Sdeps '{:jolt/build {:embed ["resources"]}}' -A:durable-wal-chunks-test);;
  dev) main=jdbc.chdb-durable-wal-chunks-test; flags=(--dev);;
  *) exit 64;;
esac
sha256sum "$0" "$JOLT_BIN" deps.edn resources/jdbc/chdb/wal_chunks.ss src/jdbc/chdb/durable/wal* \
  test/jdbc/chdb_{durable_wal_chunks_test.cljc,wal_landing.clj} >"$out/inputs"
"$JOLT_BIN" -Srepro "${args[@]}" -Spath >"$out/repro.paths"
"$JOLT_BIN" "${args[@]}" -Spath >"$out/build.paths"
cmp "$out/repro.paths" "$out/build.paths"
timeout -k 10s 600 "$JOLT_BIN" "${args[@]}" build -m "$main" "${flags[@]}" -o "$out/build/wal" >"$out/build.log" 2>&1
cp "$out/build/wal" "$out/moved/wal"
sha256sum "$out/moved/wal" >"$out/binary.sha"
(
  cd "$out/moved"
  if [[ $mode == dev ]]; then
    JOLT_CHDB_REQUIRE_WAL_CHUNKS=true timeout 120 ./wal >"$out/tests.log" 2>&1
    grep -Fx '0 failures, 0 errors.' "$out/tests.log"
  else
    for action in write read; do
      timeout -k 5 240 ./wal "$action" "$out" local >"$out/$action.log" 2>&1
    done
    grep -Fx ':confirmed 8576' "$out/write.log"
    grep -Fx ':recovered 8576 :head-unchanged true :native true' "$out/read.log"
  fi
)
sha256sum --quiet -c "$out/inputs" "$out/binary.sha"
