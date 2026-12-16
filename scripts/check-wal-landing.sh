#!/usr/bin/env bash
# From the driver root via the pinned Chez wrapper. Use an absolute fresh output path.
set -euo pipefail
umask 077
out=${1:?output directory}
[[ $out == /* && ( $2 == local || $2 == minio ) ]] || exit 64
mkdir "$out"
mkdir "$out"/{store,tmp,prior}
export TMPDIR=$out/tmp
pin=6e30933169a39fb4f2f1fcf25150802f81e8e5f0
git archive "$pin" src resources deps.edn | tar -xC "$out/prior"
cmp deps.edn "$out/prior/deps.edn"
sha256sum "$0" "$JOLT_BIN" "$JOLT_CHDB_LIB" deps.edn test/jdbc/chdb_wal_landing.clj \
  src/jdbc/chdb/durable/wal* resources/jdbc/chdb/wal_chunks.ss >"$out/manifest"
paths=$("$JOLT_BIN" -Srepro -A:durable-wal-chunks-test -Spath)
[[ $paths == ./test:./src:./resources:* ]]
prior="./test:$out/prior/src:$out/prior/resources:${paths#./test:./src:./resources:}"
printf '%s\n' "$paths" "$prior" >"$out/paths"
endpoint=local
if [[ $2 == minio ]]; then
  export NO_PROXY=127.0.0.1 no_proxy=127.0.0.1
  image=quay.io/minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e
  cid=$(docker run --pull never -d -p 127.0.0.1::9000 -e MINIO_ROOT_USER=MINIOACCESS \
    -e MINIO_ROOT_PASSWORD=MINIOSECRET -e MINIO_BROWSER=off -e MINIO_UPDATE=off "$image" server /data)
  echo "$cid" >"$out/container"
  trap 'docker stop "$cid" >"$out/stopped"' EXIT
  endpoint=http://$(docker port "$cid" 9000/tcp)
  [[ $endpoint =~ ^http://127\.0\.0\.1:[0-9]+$ ]]
  curl --retry 15 --retry-delay 1 --retry-all-errors --max-time 2 -fsS "$endpoint/minio/health/live"
fi
for step in write prior current; do
  cp=$paths
  mode=read
  if [[ $step == prior ]]; then cp=$prior; fi
  if [[ $step == write ]]; then mode=write; fi
  JOLT_CACHE_DIR="$out/cache-$step" timeout -k 10 300 "$JOLT_BIN" -Srepro -Scp "$cp" \
    -m jdbc.chdb-wal-landing "$mode" "$out" "$endpoint" >"$out/$step.log" 2>&1
  tail -1 "$out/$step.log"
done
grep -Fxq ':confirmed 8576' "$out/write.log"
grep -Fxq ':recovered 8576 :head-unchanged true :native true' "$out/current.log"
grep -Fxq ':recovered 8576 :head-unchanged true :native false' "$out/prior.log"
sha256sum --quiet -c "$out/manifest"
if [[ $2 == minio ]]; then
  docker logs "$cid" >"$out/minio.log" 2>&1
  docker stop "$cid" >"$out/stopped"
  trap - EXIT
  docker rm -v "$cid"
fi
