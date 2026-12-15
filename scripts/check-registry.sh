#!/usr/bin/env bash
# Run via jolt-with-chez-10.4.1 locally. Each adapter owns a fresh runtime.
set -euo pipefail
bin=${JOLT_BIN:?absolute Jolt executable}
out=${1:?receipt directory}
mkdir -p "$out"
case "${CHDB_SWARM_LANE:-pr}" in
  pr) seconds=300 ;;
  nightly) seconds=1200 ;;
  extended) seconds=7200 ;;
  *) exit 64 ;;
esac
for provider in fork upstream; do
  alias=-A:test
  main=jdbc.chdb-fork-runner
  db=casselc_db.git/3f724e7e1119161a44a70a47f0d9a0f3f365f704
  time=80e5fc22d9ddd8ee2f2f525580fbc643d0ecba4c
  if [[ $provider == upstream ]]; then
    alias=-A:upstream-db:test
    main=jdbc.chdb.upstream-runner
    db=jolt-lang_db.git/d935baaff2a787b682f2acb3feb15ffde472d1a7
    time=f5f94685c510076594c17f39b8c51d652b0837d8
  fi
  cp=$("$bin" -Srepro "$alias" -Spath)
  printf '%s\n' "$cp" | tr : '\n' >"$out/$provider.paths"
  # Verify physical namespace providers. Reject an extra local source as well.
  python3 - "$out/$provider.paths" "$db" "$time" <<'PY'
from pathlib import Path
import sys, zipfile
paths = [Path(p) for p in Path(sys.argv[1]).read_text().splitlines()]
for name, expected in [('db/jdbc_shim.clj',sys.argv[2]), ('jolt/time.clj','jolt-lang_time.git/'+sys.argv[3])]:
    found = []
    for path in paths:
        if path.suffix == '.jar' and path.is_file():
            with zipfile.ZipFile(path) as jar:
                if name in jar.namelist():
                    found.append(path)
        elif (path/name).is_file():
            found.append(path.resolve())
    if len(found) != 1 or expected+'/' not in str(found[0]):
        raise SystemExit(f"Unexpected {name} providers: {found}")
PY
  timeout -k 10s "$seconds" "$bin" -Srepro "$alias" -m "$main" 2>&1 | tee "$out/$provider.log"
  grep -Fx ":registry-suite :$provider :passed" "$out/$provider.log"
done
