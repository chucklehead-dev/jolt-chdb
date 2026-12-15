# DB fork retirement

See the [published DB qualification](published-fork.md) for the current fork pin,
required batch gates and isolated measurements.

See the [batch fix and upstream review](review.md) for follow-up tests,
performance measurements and proposed operation contracts. The baseline
below records the original experiment with the published pins.

Baseline 2b340feb, stock Jolt 0.8.34 Linux amd64, libchdb 26.7.3,
jolt-hegel 0.9.2 and libhegel 0.53.2. The original -Srepro -M:test passed
before extraction. The original baseline used casselc/db cb06349c and time 80e5fc22.
Compare unmodified jolt-lang/db d935baaf with its own time f5f94685.

| Existing contract | Candidate | Promotion gate |
|---|---|---|
| db.driver/Driver descriptor and registration | db.jdbc-shim/register-driver! map | JDBC conformance and classpath isolation |
| Open, close and execute-handle | Shared native engine | Exact counts, types, lifecycle and costs |
| No transactions or generated keys | Upstream issues SQL for both | Recording tests must show zero execution before promotion |
| Ordered non-atomic batches | Per-group execution | Observe partial writes, no fabricated rollback |
| Logical database | Validate before opening the process anchor | Reject invalid names without claiming a path |
| db.export/QueryBytesDriver | Scoped vendor operation | Preserve bounds, encoded bytes, cleanup and throughput |
| driver-context for inserts and Durable | Scoped vendor operation | Wrong driver, closed connection and returned lease rejected |
| read-only-driver-context | Observation operation | No transaction, I/O or mutation |
| extension-operation | Shim error translation | Preserve JDBC causes, redaction and callback domains |
| Pooling and reduction | Upstream leases and materialized fallback | Stale borrower rejection, safe reuse and measured memory |

Durable registration and consumers stay fork-backed until a public extension
contract is published and independently qualified. Never combine providers
in the same process or treat the experimental graph as an application default.

## How to run

The ordinary upstream entrypoint is experimental and lives on the
:upstream-db alias. Require jdbc.chdb.registry before opening a connection.
Use jdbc.chdb.registry/typed-param for nullable parameters in this graph.
It does not provide the fork's jdbc.chdb or Durable façade.
Do not request transactions or keys on unmodified DB. A key request can
execute a write. Never use this graph for production workloads.

Run from the driver root with an absolute JOLT_BIN pointing to stock
0.8.34, JOLT_CHDB_LIB pointing to verified 26.7.3, HEGEL_CACHE_DIR for
libhegel 0.53.2 and OUT set to a new evidence directory.

```sh
C=/home/chuck/ai-src/tools/jolt-with-chez-10.4.1
"$C" "$JOLT_BIN" -Srepro -A:test -m hegel.install
"$C" bash scripts/check-registry.sh "$OUT/registry"
"$C" "$JOLT_BIN" -Srepro -M:test
```

The comparison verifies DB and time source paths, then runs the two
providers in fresh processes. The original provider is the default. CI
runs the comparison on 26.7.3, alongside the independent aggregate.
CHDB_SWARM_LANE selects pr (30 cases, 20 steps), nightly (200, 50) or
extended (1000, 100). Scalar properties use at least 100 valid cases.
Set HEGEL_SEED to a printed unsigned decimal seed to replay. A failing
property throws with the Hegel result for shrinking and diagnosis.
Native storage path changes require a fresh process.

### Local proposal only

Read the [upstream proposal](upstream-proposal.md). Set DB_PROTOTYPE to an
absolute path at the reviewed DB prototype revision. The following local
comparison is separate from unmodified upstream qualification.

```sh
selection="{:aliases {:prototype {:override-deps {jolt-lang/db {:local/root \"$DB_PROTOTYPE\"}}}}}"
"$C" "$JOLT_BIN" -Srepro -Sdeps "$selection" -A:upstream-db:prototype:test \
  -m jdbc.chdb.upstream-runner prototype
"$C" "$JOLT_BIN" -Srepro -Sdeps "$selection" -A:upstream-db:prototype:test \
  -m jdbc.chdb.vendor-probe
```

The native probe accepts only a fixed insert target and bounded SQL export
requests. Its writer uses the real Durable queue, control logic and checkpoint
operation over a memory backend with model backup bytes. A recovered head
is required for an available observation. These probes do not qualify real
Durable recovery, S3, callback domains or compatibility with oscope.

### Benchmarks

The benchmark expects the clean 2b340feb Git dependency in the default
Jolt gitlibs cache. The base graph uses that revision's source and resources
with this repository's unchanged production pins. Each measurement uses
a fresh process and checks the native reference count after every workload.

```sh
env -u DB_PROTOTYPE "$C" bash scripts/bench-registry.sh "$OUT/ordinary"
DB_PROTOTYPE="$DB_PROTOTYPE" "$C" bash scripts/bench-registry.sh "$OUT/vendor"
python3 scripts/registry-report.py "$OUT/ordinary" base fork up
python3 scripts/registry-report.py "$OUT/vendor" base fork prototype
```

Use a quiet host. Each workload has five warmups. Each of the six provider
orders runs once, followed by a seventh baseline-first round. A batch is
ten writes on a fresh prepared statement. The concurrent read sample is
two workers performing ten 100-row reads each. Early reduction measures
the complete call through the first row including cleanup. The adapter uses
upstream's materialized fallback. No streaming or allocation-free behavior
is inferred. RSS includes startup and all loaded namespaces. Scheme allocation
counters exclude native heap allocations. Sample sizes make tail estimates
sensitive to scheduling. Review repeatable regressions before promotion.

## Qualification and decisions

Local Linux amd64 checks on 2026-12-14 used Chez 10.4.1 through the workspace
wrapper. The driver worktree is based on published 2b340feb. The separate
upstream DB worktree contains prototype 4ec8c712408cb7c6f8052ee816490c6b8289f7de.
These results do not authorize switching the default.

| Check | Evidence |
|---|---|
| Original, extracted and final fork aggregate | Passed on 0.8.34 |
| 0.8.6 ordinary JDBC | Passed. Full aggregate still fails the existing strict UTF-8 Durable prerequisite |
| Native Durable core | Passed, including backup and restore |
| Owned statement and stream suites | 17 tests / 15,606 assertions and 12 tests / 86 assertions passed |
| Shared Hegel PR lane | Each provider passed 100 scalar cases and six 30-case swarms with a 20-step budget |
| Scheduled budget, seed 20261214 | 1,400 fork and 1,600 upstream valid cases with 50-step swarm budgets. See [receipt](receipt.json) |
| Pool | Additional 30 cases on upstream. Upstream also passed at uint64 seed 18446744073709551615 |
| Compatibility blockers | Eight recording-driver probes observed execution on d935baaf. All eight rejected before SQL on the local patch |
| DB prototype | 316 checks on SQLite, 473 with PostgreSQL 17 enabled (including SQLite) |
| Vendor proposal | Real Parquet, bounded failure, insert, cancellation, close versus insert, stale lease and wrong driver passed. Model-backed checkpoint and observation passed |

**Batch semantics.** Reusing the same prepared statement for two one-row
batches produced [1 1 2] on the fork and [1 2] upstream. The fork retains
its prior batch. Use fresh statements per batch and review a separate
fork correction if the migration is delayed. An upstream batch stops at
the first error, retaining earlier successful writes. Do not retry the
whole batch as if it had rolled back. No transaction emulation is provided.

**Adapter limits.** The experimental adapter caps generated parameter
groups at 65,535 parameters per statement. This is a policy limit chosen
for the experiment. Revisit it against large ingestion workloads. Statement
rebinding is covered. Both shims lack clearParameters. The data swarm
uses session-local temporary tables and truncate to avoid asynchronous
delete semantics. The pool test exercises a single physical connection.
Production pooling requires session reset, logical database isolation and
cross-borrower state tests beyond stale wrapper rejection.

**Measured costs.** See [ordinary workloads](paired.md) and
[encoded workloads](vendor.md). Against published base the upstream
adapter reduced paired median open latency by 27.7% and early-reduction
latency by 25.7%. Early termination still materialized the result and
allocated about 27 MB of Scheme memory per call. The measured 10-row
throughput dropped 5%, parallel reads dropped 7.5%, and batches dropped
16.1%. The previous order-alternating run also showed weaker small-query
and parallel throughput, while batches changed direction. Prepared latency
was higher in six of seven rounds in both runs. Profile statement dispatch
and result shaping before promotion. The extracted fork's median changes
in the balanced run were within 4% on all ordinary workloads. Treat p95
and RSS separately. No performance equivalence is implied.

**Vendor comparison.** The first prototype process also loaded the Durable
test harness. It showed 16% higher RSS. Isolating the operations reduced
that gap to 0.8%. The final run showed paired throughput changes of
+0.4% for Arrow, +2.4% for 1,000-row streaming inserts and −8.1% for
Parquet. Parquet median latency changed only +0.2%. Investigate outliers
with more samples before drawing a throughput conclusion. These are
10,000-row SELECTs and a fixed-target insert. They do not measure full
telemetry ingestion, copy counts or multi-client saturation.

**Rollout.** Keep scoped operations behind a reviewed upstream API. Preserve
the fork until named-key and transaction rejection, callback domains,
cause preservation, full export validation, lease ownership and real
Durable recovery all pass against a published upstream revision. Then
qualify the engine matrix, publish the driver, align the exporter, viewer,
oscope and embedded consumers and rerun their full gates with published
pins. Roll back the dependency set together if needed. No storage format
or migration is part of this experiment.
