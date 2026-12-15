# Published fork qualification and isolated JDBC timings

[DB PR 9](https://github.com/casselc/db/pull/9) merged as
`3f724e7e1119161a44a70a47f0d9a0f3f365f704`.
[Main CI](https://github.com/casselc/db/actions/runs/49459907605) passed.
The tree matches the tested head 63147db. The PR includes the batch fix,
upstream time dependency and a test-order correction to preserve the
PostgreSQL diagnostic check. Upstream review proposals remain local.

## Qualification

Linux amd64 with Chez 10.4.1. Jolt resolved the Git dependency without a
local DB override. The convergence fixture passed with its duplicate
provider controls. The normal registry gate now requires [1 2] on reuse
and runs both batch swarms against the fork. The published upstream
comparison remains a characterization of known unsupported behavior.

* Stock Jolt 0.8.34 passed the aggregate, runtime properties, lifecycle
  swarm and terminal shutdown on chDB 26.7.3, 26.9.0 and 26.11.1.
* On 26.7.3 both registry suites passed. The published fork passed an
  additional 200 prepared and 200 plain histories at seed 20261214
  with a 50-step budget. This includes failed prefixes and reuse.
* Stock Jolt 0.8.6 passed ordinary JDBC and batch reuse. The aggregate
  reproduced the existing Durable strict UTF-8 decoder prerequisite.
  The runtime floor for ordinary JDBC remains 0.8.6.
* oscope resolved its published driver 2b340feb and this DB revision in
  the root, embedded and minimal app graphs. DuckDB also resolved this
  DB through the canonical jolt-lang/db key on both runtimes.

## Measurement method

The benchmark compares the published DB fork with jolt-lang/db d935baaf.
The driver source is the same local jolt-chdb branch with its respective
adapters. The comparison alias selects the published upstream DB, time
80e5fc22 and clojure.jdbc 9fc25d66. Verify that all classpath entries
outside the DB and adapter match the normal test graph. This controls
the two dependency differences in the earlier experiments. The proposed
upstream patches are absent. Qualification uses the ordinary dependencies.

From jolt-chdb, set JOLT_BIN to stock Jolt 0.8.34 and JOLT_CHDB_LIB to
libchdb 26.7.3. Use the pinned wrapper and two fresh output directories.

```sh
"$C" bash scripts/profile-isolated.sh "$OUT/forward" forward
"$C" bash scripts/profile-isolated.sh "$OUT/reverse" reverse
```

Each workload gets a fresh process per provider and round. Alternate
provider order across seven pairs, then reverse the workload order and
starting provider for another seven. Timed submissions follow five warmups.
Measure 60 ten-row writes or 150 reads. Separately record 25 samples
of native query elapsed time. Assert ten engine calls per batch and one
for all other operations. Check cumulative row count and sum on writes.
The engine samples come from different calls and cannot be subtracted
from JDBC latencies. This shared machine also ran other qualification
work during part of the first run. Treat the numbers as directional.

## Results

Throughput changes are median paired percentages relative to the published
fork. The final column counts pairs where upstream throughput fell.

| Workload | Forward | Reverse | All 14 | Lower |
|---|---:|---:|---:|---:|
| Ten fresh-statement batch entries | −4.3% | −4.3% | −4.27% | 8 |
| Ten values in one statement | −0.1% | +26.0% | +11.17% | 6 |
| Ten-row read | +10.8% | +7.2% | +9.01% | 3 |
| Prepared scalar | +2.9% | −3.6% | +0.54% | 7 |

**Keep batch performance under review.** Both orders showed lower median
throughput and higher median latency in five of seven pairs. Individual
throughput changes ranged from −37.7% to +34.0%. Separately sampled engine
throughput also fell by 1.96% across all pairs. The data cannot assign the
cost to dispatch. Scheme allocations fell from about 208 KB to 192 KB per
batch. A multi-row statement used about 52 KB, but collapsing ten submissions
changes error visibility and partial writes. Keep it opt-in.

Ten-row reads improved in 11 pairs with common dependencies. The earlier
small-read loss did not recur. Prepared throughput moved in both directions.
Next compare driver-only costs with a recording adapter and repeat on a quiet
host with the default dependency pairs. Parallel reads and Parquet remain
open. The published upstream registry still lacks the proposed operations.

The [per-run reports](isolated-results.md) include p95, allocation and RSS.
Raw samples, classpaths, commands and qualification receipts are in the
workspace artifact directory
`jolt-0834-compat-20261214/db-retirement/published9`.
