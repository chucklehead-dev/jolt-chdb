# DB retirement review • 2026-12-14

**Recommendation** Land the fork repair independently. Keep the production
pin until that revision is published and qualified. Review the first two
upstream changes for submission and seek API feedback on the third. All
changes are local. This work leaves oscope and both production drivers alone.

## Decisions and evidence

| Change | Why | Cost or decision |
|---|---|---|
| casselc/db 50fc39c on cb06349c | Both statement types replayed a row, giving [1 1 2] instead of [1 2]. Detach before dispatch, including failures. | Reusing a statement now requires explicitly queuing each new batch. Earlier writes may persist. Never automatically replay a failed batch. |
| casselc/db 1f5f206 | The old time dependency failed namespace loading on stock Jolt 0.8.34. Adopt upstream time 80e5fc22 already used in jolt-chdb. | Separate commit for dependency review. Retain Jolt 0.8.6 support. |
| jolt-lang/db 95a3fc8 on d935baaf | Upstream already consumed successful prepared batches. Address failed and plain submissions, stale keys and clearBatch. | Keep driver-specific rollback. SQLite and PostgreSQL prepared groups rolled back. Plain and chDB batches kept the successful prefix. |
| 17984e0 | Reject explicit unsupported requests with SQLState 0A000 before SQL. Support flat transactions. | Keep registration stable over each physical connection and its leases. Reconnect pools after registration changes. |
| 13a6cd7 | Invoke named callbacks on an owned connection with lease checks and error translation. | Close waits for synchronous work. Decide whether to accept this API and how to retain redacted causes before rollout. |

See the [maintainer proposal](upstream-proposal.md) for the exact API.
The local DB branches are fix/consume-jdbc-batches and
review/upstream-db-contributions. Export the review series from the latter
with `git format-patch d935baaf..13a6cd7`.

## Operation designs to review

Keep policy and encoding in drivers. Pass a registered keyword and data to
the shim. It verifies vendor, open lease and operation, rejects reentry and
direct handle returns, and releases its guard even after a callback throws.
Only trusted drivers may implement callbacks. The shim cannot prevent a
handle hidden in a collection or retained by a closure. Ordinary SQL still
requires the driver's native serialization. Document lock order and test
pool shutdown before promotion. Avoid callbacks that wait on close.

| Owner and proposed operation | Request and result | Evidence and remaining work |
|---|---|---|
| chDB :bytes | SQL, parameters, format, row and byte caps → owned bytes and size | Probe uses unparameterized SQL with explicit caps. Test full format validation, cancellation and copy costs. |
| chDB :insert | Validated destination, format and chunks → completion counts | Fixed JSONEachRow target tested with cancellation and concurrent close. Keep streaming synchronous. Document partial writes and bound buffers before generalizing. |
| Durable :observe and :checkpoint | Read-only observation or explicit checkpoint request → owned status | No implicit SQL for observation. Model-backed publication only. Keep fencing and recovery outside DB. Require independent real recovery. |
| DuckDB :append | Table, columns and rows → count | Appender respects the current transaction. Validate column types and failure cleanup across pool reuse. |
| DuckDB :parquet | Parameterized query and limits → owned Parquet bytes and size | Byte cap and framing tested. Require content round trip and memory profiling. |

If upstream declines generic operations, keep ordinary JDBC on the registry
and design explicit vendor connections. This changes lifetime, pooling and
cancellation at call sites. Avoid exposing raw handles or opening a hidden
second connection, which would break transaction visibility.

## Qualification

* Fork SQLite passed 299 checks on each of Jolt 0.8.6 and 0.8.34. PostgreSQL
  17 plus SQLite passed 382 on 0.8.34. Each run included 100 Hegel histories
  per statement type with a 35-step budget, duplicate values, clear, failed
  prefixes, empty submissions and recovery. The SQLite model compares the
  stored multiset after each transition.
* The review stack passed 526 DB checks including PostgreSQL 17. All eight
  unsafe chDB requests used recording doubles and rejected before SQL.
  Native vendor probes and the model-backed Durable probe passed.
* Both candidates passed the chDB registry suite with 30 additional histories
  per statement type and a 20-step budget. Use the fixed fork runner mode
  or upstream review mode only with the respective patched DB checkout.
  The two batch properties also passed 200 histories each per candidate
  at seed 20261214 with a 50-step budget (800 total). Both published
  controls passed without DB overrides. They reproduced the fork replay
  and all eight unguarded upstream dispatches on recording doubles.
* DuckDB probe 1f49ee1 passed 19 control checks and 22 review checks. The
  control dispatched SAVEPOINT. The review issued no savepoint SQL.
  Reproduction still uses the isolated FFI correction and two test-only
  adjustments described in jolt-duckdb research/db-retirement/README.md.

## Performance follow-up

See [forward](batch-forward.md) and [reverse](batch-reverse.md). These compare
the fixed fork 1f5f206 with unmodified upstream d935baaf using the experimental
chDB adapter and each provider's own time pin. The [earlier comparison](paired.md)
used the published driver as baseline. These measurements cannot isolate the
cost of the proposed upstream patches.

Each run alternated provider order across seven fresh-process pairs.
The second reversed workload order and the starting provider. Each write
sample inserts ten values. Check cumulative count and sum after each phase.
The read uses 100 rows. Parallel includes two connections and ten reads each.
Positive paired throughput changes favor upstream.

| Workload | Forward | Reverse |
|---|---:|---:|
| Fresh prepared batch | +2.1% | −0.1% |
| Reused prepared batch | +5.6% | −1.4% |
| Single multi-row statement | −26.3% | +15.8% |
| Read | −8.8% | +29.1% |
| Parallel | +3.4% | ≈0% |

The apparent multi-row regression reversed. The last batch phase was slow
on both providers in both orders. This suggests sensitivity to run position.
The measurements do not establish a cause or performance equivalence.
A single multi-row insert used about 52 KB of Scheme allocation versus
190–207 KB for ten submissions and was faster in both runs. Keep that an
explicit ingestion option. Automatic rewriting could change partial effects,
counts, parameter limits and error visibility.

Next isolate one workload per process, hold the time dependency constant,
compare the review stack directly, and collect native timings and GC pauses.
Repeat the original 10-row, prepared and Parquet cases. Require review of
repeatable regressions before promotion. Do not infer full-ingest performance
from these probes.

Run scripts/profile-batch.sh from jolt-chdb through the pinned Chez wrapper.
Set DB_FORK to the clean fixed checkout, JOLT_BIN to stock Jolt 0.8.34 and
JOLT_CHDB_LIB to libchdb 26.7.3. Supply a fresh output directory and forward
or reverse. Each run records classpaths, checksums, samples and RSS.
