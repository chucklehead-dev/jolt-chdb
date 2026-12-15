# DB fork retirement

Baseline 2b340feb, stock Jolt 0.8.34 Linux amd64, libchdb 26.7.3,
jolt-hegel 0.9.2 and libhegel 0.53.2. The original -Srepro -M:test passed
before extraction. Production stays on casselc/db cb06349c and time 80e5fc22.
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
