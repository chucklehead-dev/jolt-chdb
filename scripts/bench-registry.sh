#!/usr/bin/env bash
# Run from the driver root through the pinned Chez wrapper.
set -euo pipefail
out=${1:?fresh result directory}
mkdir "$out"
bin=${JOLT_BIN:?absolute Jolt executable}
sha=2b340febd5b700f2ed50d388c61dd1cdf32917e7
base="${HOME}/.jolt/gitlibs/https___github.com_chucklehead-dev_jolt-chdb.git/$sha"
test "$(git -C "$base" rev-parse HEAD)" = "$sha"
test -z "$(git -C "$base" status --porcelain --untracked-files=no)"
candidate=up
main=jdbc.chdb-registry-bench
expected=7
if [[ -n ${DB_PROTOTYPE:-} ]]; then
  candidate=prototype
  main=jdbc.chdb-vendor-bench
  expected=3
  git -C "$DB_PROTOTYPE" rev-parse HEAD >"$out/prototype.rev"
fi
sha256sum "$0" bench/jdbc/chdb_{registry,vendor}_bench.clj "$bin" "${JOLT_CHDB_LIB:?}" >"$out/manifest"
for round in {1..7}; do
  case $round in
    1|7) order=(base fork "$candidate") ;;
    2) order=("$candidate" fork base) ;;
    3) order=(fork base "$candidate") ;;
    4) order=("$candidate" base fork) ;;
    5) order=(base "$candidate" fork) ;;
    6) order=(fork "$candidate" base) ;;
  esac
  for provider in "${order[@]}"; do
    args=(-A:test)
    case $provider in
      base) args=(-Sdeps "{:aliases {:published {:replace-paths [\"bench\" \"$base/src\" \"$base/resources\"]}}}" -A:test:published) ;;
      prototype) args=(-Sdeps "{:aliases {:prototype {:override-deps {jolt-lang/db {:local/root \"$DB_PROTOTYPE\"}}}}}" -A:upstream-db:prototype:test) ;;
      up) args=(-A:upstream-db:test) ;;
    esac
    "$bin" -Srepro "${args[@]}" -Spath >"$out/$provider.cp"
    if [[ $provider == base ]]; then
      grep -Fq "$base/src" "$out/base.cp"
      if grep -Eq '(^|:)\.?/?src:' "$out/base.cp"; then exit 1; fi
    fi
    log="$out/$round-$provider.log"
    /usr/bin/time -f 'RSS %M' -o "$log.rss" timeout -k 10s 180s "$bin" -Srepro "${args[@]}" \
      -m "$main" "$provider" >"$log" 2>&1
    test "$(grep -c '^SAMPLE ' "$log")" = "$expected"
    echo "$round $provider"
  done
done
