# Proposal for jolt-lang/db maintainers

**Status** Local prototype for review, based on d935baaff2a787b682f2acb3feb15ffde472d1a7.
The proposed API has two independent parts. Both can be reviewed without chDB.

## Prevent execution for unsupported features

A registered engine can support neither transactions nor generated keys.
The existing :returning? false means the driver can report an insert ID.
An application asking for keys can therefore write successfully before
discovering the feature is unavailable. Similarly, the shim issues BEGIN
when disabling autocommit, even for a nontransactional engine.

Allow an explicit opt-out in the registration map.

```clojure
{:transactions :none
 :generated-keys :none}
```

A missing declaration preserves current behavior. Raise SQLException with
SQLState 0A000 before changing state or calling the backend. Apply this to
transaction boundaries, savepoints, prepared keys by flag or column name,
next.jdbc return-keys and generated-key batches. A no-op setAutoCommit(true)
remains legal. Leave SQL text classification to drivers.

Tests use a recording driver. The same eight requests that dispatch SQL
on d935baaf must have an empty execution log with the opt-outs. Existing
drivers retain their normal transaction and key behavior.

## Scope vendor-specific operations to an open connection

Allow registration of an optional :operations map from keywords to synchronous
functions of two arguments, the driver's internal handle and a request value.
Provide one public function in db.jdbc-shim.

```clojure
(shim/driver-operation connection :vendor :operation request)
```

The caller supplies a shim connection and an expected registered vendor.
The shim validates the connection, checks the lease is still open, checks
vendor and operation, invokes the registered function and translates tagged
SQL exceptions. Capture the operation registration at open and propagate it
to a lease. No arbitrary caller function is given a handle. No SQL,
transaction preflight or validity query is implicit. This permits a driver
to implement a pure observation. Individual callbacks own validation, bounds,
serialization with engine operations, error redaction and resource cleanup.

The prototype serializes close and operation dispatch on the lease. A
concurrent close waits. Nested dispatch and reentrant close are rejected.
Returning the handle directly is rejected. This is a contract with trusted
drivers. The shim cannot prevent a buggy driver from retaining a handle,
wrapping it in a collection or returning deferred work. Driver callbacks
must finish synchronously and return owned data. The downstream test holds a real
stream insert open while a second thread attempts to close its connection.

## Review points

* Keeping the handle private preserves ordinary JDBC ownership and avoids
  a second connection lifetime for clients. An explicit vendor connection API
  remains an alternative if generic dispatch is declined. That would change
  callers, pooling and cancellation responsibilities.
* Holding a lease lock across a callback can delay close. Investigate lock
  ordering with pool shutdown and concurrent statement use before adoption.
  The prototype does not serialize every JDBC statement or promise safe
  concurrent use of a single JDBC connection.
* Decide whether the existing SQL exception conversion should retain a
  redacted cause. SQLState and code alone cannot reproduce all diagnostics
  currently available through the fork.
* Keep ordinary db registration free of chDB encoding, WAL, fencing and
  storage-policy concepts. Do not make an operation registry a prerequisite
  for a conventional driver.

The local patch is on branch prototype/chdb-registry in the DB checkout.
Run the existing DB test entrypoint against SQLite and a disposable
PostgreSQL instance. The self-contained registry tests use a fake driver.
The downstream driver tests exercise leases, callback failure, native
cancellation and model-backed checkpoint publication. No upstream submission
or publication has been made.
