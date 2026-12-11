# Database setup

```go
err := mdbmv.Setup(ctx, database, []mdbmv.Config{
    {ViewName: "orders_mv", Source: mdbmv.Source{
        Collection: "orders", Fields: []string{"status", "total"},
    }},
})
```

`database` is a borrowed `*mongo.Database`. `Setup` copies and validates every
configuration before touching it, derives majority/primary database handles,
and leaves the caller's client open. The API prepares the database; it launches
no workers, leases, streams, or listeners. [Engine](lifecycle.md) provides automatic
lifecycle and materialization. The caller must exclusively reserve output/internal collections
for this engine and supply an ordinary application database.

Before any writes, setup checks every configured namespace and durable record
for the requested views, server family/FCV/topology, collection metadata and
UUIDs, permissions, indexes, and compatibility. Output/internal structures can
remain if a later setup operation fails. A new view's lease and all its resume
records become visible together in a snapshot/majority transaction. Timestamps
are assigned with server `$currentDate` operators before commit. An existing
view's progress and lease are never rewritten by setup. Compatibility reads
use a snapshot transaction so a concurrent refresh/initialization cannot appear
as a partial record set. Dead letters are validated with bounded cursor batches.

Concurrent compatible initializers adopt one complete state. Incompatible
fingerprints produce `ConfigMismatch`; malformed schemas, positions, counters,
record sets, or changed input UUIDs produce `StateMismatch`. Index conflicts
produce `IndexConflict` without repair. Deployment/profile failures produce
`UnsupportedDeployment`; versions outside the embedded manifest produce
`UnsupportedMongoDBVersion`; infrastructure/authentication failures produce
`SetupFailed`. Causes remain available through `errors.Unwrap`.

Each operation/transaction has a deadline using the smallest configured
`operationTimeoutMs`. A setup retry round uses the smallest `flushAttemptLimit`,
`retryMinMs`, and `retryMaxMs` across the set. Network/timeouts, transient
transaction and unknown-commit labels, duplicate-key initialization races, and
server codes 6, 7, 24, 50, 89, 91, 112, 189, 244, 251, 262, 10107, 11600,
11602, 13435 retry with bounded exponential jitter. Other errors fail promptly.
Cancellation interrupts backoff. Cursors/aborted transactions have a separate
finite cleanup context. Unknown initialization commits are resolved by rereading
complete compatible state or trying absent-state initialization again; this
exception does not apply to future materialization transactions.

## Metadata and permissions

The setup allowlist is embedded from [supported-releases.json](supported-releases.json).
Only family 8.0 with stable FCV 8.0 is enabled. The tested scope for that family
is the [conformance report](conformance.md). `buildInfo`, `hello`, `getCmdLineOpts`,
`getParameter`, and `connectionStatus` establish capabilities and privileges.
Standalone and shard/config-server direct connections fail. No external version
or lifecycle service is consulted. Unknown metadata fails closed.

Authenticated deployments need these grants, evaluated by resources/actions,
including MongoDB wildcard resources:

| Resource | Actions |
| --- | --- |
| Cluster | `getCmdLineOpts`, `getParameter` (commands establish availability) |
| Supplied database | `listCollections` |
| Sources/lookups | `find`, `changeStream` |
| Output/internal collections | `find`, `insert`, `update`, `remove`, `createCollection`, `createIndex`, `listIndexes` |
| `config.collections`, through mongos | `find` |

Authorization-disabled status is established from server startup options,
including key-file authentication, rather than an empty user list. Authentication
or metadata access failures precede all setup writes. The engine does not change
users, roles, source indexes, shard keys, validators, or collection options.

On MongoDB 8.0 only, the adapter isolates shard-key inspection to majority reads
of `config.collections`, checking exact `{_id: 1}`, collection UUID, and the
tracked-unsharded `unsplittable` flag. This internal metadata dependency requires
revalidation before supporting another family. Namespace limits count UTF-8
bytes: 255 for unsharded collections, 235 for sharded inputs. Metadata listings
are filtered to one exact collection name; data/index cursors use batch size 1.
Declared encrypted join paths (including overlapping ancestors/descendants),
capped/time-series/views, output validators,
output/internal TTL indexes, and unsupported unique indexes are rejected.
Unrelated encrypted input fields and harmless explicit validation defaults are
accepted. A pre-existing non-unique index can coexist with a required unique
index; equivalent indexes that prevent creation cause `IndexConflict`.

The [MongoDB limits](https://www.mongodb.com/docs/v8.0/reference/limits/) and
[config database reference](https://www.mongodb.com/docs/v8.0/reference/config-database/)
document the namespace ceilings and metadata dependency. Broader driver mappings
and unverified future capabilities are in [driver-capabilities.md](driver-capabilities.md).
