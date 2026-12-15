#!/usr/bin/env bash
# Invoke through the pinned Chez wrapper from the jolt-chdb root.
set -euo pipefail
out=${1:?new output directory}
bin=${JOLT_BIN:?}
mkdir "$out"
sha256sum "$0" deps.edn bench/jdbc/chdb_{isolated_bench,registry_bench,batch_profile}.clj \
  scripts/registry-report.py "$bin" "${JOLT_CHDB_LIB:?}" >"$out/manifest"
# Compare only published sources. Hold time and clojure.jdbc at the fork's pins.
matched='{:aliases {:matched {:extra-paths ["experimental"] :override-deps
 {jolt-lang/db {:git/url "https://github.com/jolt-lang/db.git" :git/sha "d935baaff2a787b682f2acb3feb15ffde472d1a7"}
  io.github.jolt-lang/time {:git/url "https://github.com/jolt-lang/time.git" :git/sha "80e5fc22d9ddd8ee2f2f525580fbc643d0ecba4c"}
  io.github.yogthos/clojure.jdbc {:git/url "https://github.com/yogthos/clojure.jdbc.git" :git/sha "9fc25d66492164ce204960d6d7b1531e194e2193"}}}}}'
for provider in fork up; do
  args=(-A:test)
  expected=casselc_db.git/3f724e7e1119161a44a70a47f0d9a0f3f365f704/clj
  if [[ $provider == up ]]; then
    args=(-Sdeps "$matched" -A:test:matched)
    expected=jolt-lang_db.git/d935baaff2a787b682f2acb3feb15ffde472d1a7/clj
  fi
  "$bin" -Srepro "${args[@]}" -Spath | tr ':' '\n' >"$out/$provider.paths"
  grep -Fq "$expected" "$out/$provider.paths"
  grep -Fq 'jolt-lang_time.git/80e5fc22' "$out/$provider.paths"
  grep -Fq 'clojure.jdbc.git/9fc25d66' "$out/$provider.paths"
  test "$(grep -Ec '_db.git/.*/clj$' "$out/$provider.paths")" = 1
done
# The adapter source and DB resources are the only permitted differences.
diff -u <(grep -Ev '(_db.git/|^\./experimental$)' "$out/fork.paths") \
        <(grep -Ev '(_db.git/|^\./experimental$)' "$out/up.paths")
case ${2:-forward} in
  forward) workloads=(batch multi read prepared); first=1 ;;
  reverse) workloads=(prepared read multi batch); first=0 ;;
  *) exit 64 ;;
esac
echo "${2:-forward}" >"$out/order"
for name in "${workloads[@]}"; do
  dir="$out/$name"
  mkdir "$dir"
  for round in {1..7}; do
    order=(fork up)
    if (( round % 2 != first )); then order=(up fork); fi
    for provider in "${order[@]}"; do
      args=(-A:test)
      if [[ $provider == up ]]; then args=(-Sdeps "$matched" -A:test:matched); fi
      log="$dir/$round-$provider.log"
      /usr/bin/time -f 'RSS %M' -o "$log.rss" timeout -k 10s 120s "$bin" -Srepro "${args[@]}" \
        -m jdbc.chdb-isolated-bench "$provider" "$name" >"$log" 2>&1
      test "$(grep -c '^SAMPLE ' "$log")" = 2
    done
  done
  python3 scripts/registry-report.py "$dir" fork up | sed 's/the published driver/the published DB fork/' >"$dir/report.md"
  echo "$name complete"
done
