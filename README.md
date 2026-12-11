# mdbmv

<p align="center">
  <img src="docs/logo.png" alt="Gopher holding the cubes of a MongoDB materialized view" width="280">
</p>

Go library that keeps a materialized view aligned with the **current state** of MongoDB. For each source document it maintains one output document with the same `_id`. When the source or a lookup collection changes, the engine recomputes that document from the database, not from a historical patch.

This is an application process, not a native MongoDB view. It reads change streams, holds a lease, and writes output in transactions. Materialization does not use `$merge` or `$out`.

The contract is [spec.md](spec.md), revision 2.

## What you get

- **Eventual consistency.** With stable data and a healthy deployment, output catches up to the source. While data is still changing, the view is not an atomic snapshot: a full refresh becomes visible incrementally.
- **One leader at a time.** Even a single process takes a renewable lease. The fence increases on every tenure, so a transaction from the previous leader cannot commit after another tenure has acquired the lease.
- **Safe restart.** A checkpoint covers a contiguous prefix of events that were applied or durably dead-lettered. A crash may repeat work, and repeating it is safe. An interrupted scan is never resumed mid-way: the refresh restarts from a new boundary.
- **Isolated failures.** A document that cannot be written to the output can land in a durable dead letter. Unresolved dead letters are a visible exception to completeness. Broken state (a dropped namespace, an incompatible schema) is not repaired by restart. Repair it offline, using the procedure in [docs/errors.md](docs/errors.md).

## What you need

- MongoDB **8.0**, as a replica set or through mongos. Standalone servers, direct shard connections, and other release families are rejected. A higher server version alone does not make that family supported.
- Output collections and internal collections (`_mv_…`) reserved for this engine. No other writers.
- Go 1.27 and the driver `go.mongodb.org/mongo-driver/v2`.

The scope that was actually executed — versions, topologies, and limits — is in [docs/conformance.md](docs/conformance.md) and the [scenario matrix](docs/conformance-matrix.md).

## Usage

The zero value of `Engine` is usable. `Start` validates the configuration, prepares the database, and launches lease acquisition, renewal, and materialization. It returns before the view is ready; read status with `Health`. The MongoDB client stays with the caller.

```go
var engine mdbmv.Engine
err := engine.Start(ctx, database, []mdbmv.Config{{
    ViewName: "orders_mv",
    Source: mdbmv.Source{
        Collection: "orders",
        Fields:     []string{"status", "total"},
    },
}}, nil)
if err != nil {
    return err
}

snapshot := engine.Health()
_ = snapshot.Ready

if err := engine.RefreshFullView(ctx, "orders_mv"); err != nil {
    return err
}
return engine.Stop(ctx, nil)
```

`ParseConfigs` accepts the same content as JSON. `Setup` only prepares the database (indexes, checks, initial state) and starts no workers, for callers that drive the lifecycle themselves. Below `Engine` are narrower APIs — the fenced writer, source and lookup streams, and refresh — documented separately for callers that drive renewal and batches themselves.

| Piece | Document |
| --- | --- |
| Lifecycle, health, shutdown | [docs/lifecycle.md](docs/lifecycle.md) |
| Database setup and permissions | [docs/setup.md](docs/setup.md) |
| Writer and leases | [docs/writer.md](docs/writer.md) |
| Streams and checkpoints | [docs/source.md](docs/source.md) |
| Full refresh | [docs/refresh.md](docs/refresh.md) |
| Errors and offline repair | [docs/errors.md](docs/errors.md) |

## Try it locally

Without MongoDB, only the unit tests run. Integration tests skip when their environment variables are missing, and a skip is not acceptance.

```sh
go test ./...
go vet ./...
```

Tests against a real MongoDB use Docker. From the repository root:

```sh
bash scripts/mongodb-test-env.sh start
```

Then run the suite with the URIs and flags in [docs/test-environment.md](docs/test-environment.md). When finished:

```sh
bash scripts/mongodb-test-env.sh stop
```

The script creates only the `mdbmv-ticket02-*` containers. Do not run another suite against them at the same time: some tests inject faults on the whole server. Primary election and the rolling upgrade from 8.0.16 to 8.0.32 use a second harness, [docs/deployment-testing.md](docs/deployment-testing.md).
