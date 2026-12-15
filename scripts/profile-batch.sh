#!/usr/bin/env bash
# Run from the driver root via the Chez wrapper with a fixed DB fork checkout.
set -euo pipefail
out=${1:?new output directory}
mkdir "$out"
sequence=${2:-forward}
[[ $sequence == forward || $sequence == reverse ]]
echo "$sequence" >"$out/order"
bin=${JOLT_BIN:?}
fork=${DB_FORK:?}
git -C "$fork" rev-parse HEAD >"$out/fork.rev"
test -z "$(git -C "$fork" status --porcelain -- clj deps.edn)"
sha256sum "$0" bench/jdbc/chdb_{registry_bench,batch_profile}.clj scripts/registry-report.py "$bin" "${JOLT_CHDB_LIB:?}" >"$out/manifest"
for round in {1..7}; do
  order=(fork up)
  if [[ $sequence == reverse ]]; then shift_by=1; else shift_by=0; fi
  if (( (round + shift_by) % 2 == 0 )); then order=(up fork); fi
  for provider in "${order[@]}"; do
    args=(-A:upstream-db:test)
    if [[ $provider == fork ]]; then
      args=(-Sdeps "{:aliases {:fixed {:override-deps {jolt-lang/db {:local/root \"$fork\"}}}}}" -A:test:fixed)
    fi
    if (( round == 1 )); then
      "$bin" -Srepro "${args[@]}" -Spath >"$out/$provider.cp"
      if [[ $provider == fork ]]; then grep -Fq "$fork" "$out/fork.cp"
      else grep -Fq d935baa "$out/up.cp"; fi
    fi
    log="$out/$round-$provider.log"
    /usr/bin/time -f 'RSS %M' -o "$log.rss" timeout -k 10s 180s "$bin" -Srepro "${args[@]}" \
      -m jdbc.chdb-batch-profile "$provider" "$sequence" >"$log" 2>&1
    test "$(grep -c '^SAMPLE ' "$log")" = 5
    echo "$round $provider"
  done
done
python3 scripts/registry-report.py "$out" fork up | sed 's/the published driver/the fixed fork/' >"$out/report.md"
