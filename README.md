# mdbmv

![mdbmv: MongoDB materialized view](docs/logo.jpg)

Go implementation of the MongoDB current-state materialized-view
engine specified in [spec.md](spec.md), revision 2.

The approved plan is in [implementation-proposal.md](implementation-proposal.md).
Implementation tickets live in [.scratch/mdbmv/issues](.scratch/mdbmv/issues).
Ticket status and test evidence, rather than this plan, determine completion.

## Current scope

Implemented slices cover configuration validation, canonical fingerprints, and
database setup, fenced leases, transactional materialization and a bounded source
stream with durable prefix checkpoints. Lookup streams and full refresh are implemented; document isolation, dead letters and explicit offline repair are implemented;
engine lifecycle, conservative cached health and bounded shutdown are implemented.
The [deployment harness](docs/deployment-testing.md) exercises Engine convergence
across actual primary stepdown and rolling MongoDB 8.0.16 → 8.0.32 replacement,
plus sharded inputs through mongos. See the [complete scenario matrix](docs/conformance-matrix.md)
and [verification evidence](docs/conformance.md) for tested scope.

```go
configs, err := mdbmv.ParseConfigs([]byte(`[
  {"viewName":"orders_mv",
   "source":{"collection":"orders","fields":["status","total"]}}
]`))
if err != nil {
    // *mdbmv.Error exposes the stable InvalidConfig code.
    return err
}
fingerprint := configs[0].Fingerprint()
_ = fingerprint
```

`NormalizeConfigs` also accepts typed Go configuration values. Both entry points
copy mutable inputs and resolve defaults before validation. `CanonicalJSON`
exposes the exact fingerprint payload bytes. `Setup(ctx, database, configs)` accepts typed configurations, validates the whole
set, performs read-only preflight, creates compatible missing structures, and
initializes each view atomically. It launches no processing tasks and leaves
the caller’s client open. See [setup](docs/setup.md) for the API, permissions,
compatibility policy, and limits.

The [engine API](docs/lifecycle.md) owns setup, acquisition, renewal, recovery,
refresh serialization and shutdown. Its zero value supports `Start`, `Stop`,
`RefreshFullView` and cached `Health`. The optional observer uses bounded,
best-effort delivery.

The [fenced writer API](docs/writer.md) acquires renewable leases and applies
bounded current-state batches with lossless BSON IDs and causal ordering. It
launches no background tasks; callers drive renewal and batches.
`tenure.RunSource(ctx)` additionally owns a source reader and flush loop after a
complete baseline exists. `tenure.RunStreams(ctx)` processes source and lookup
notifications with bounded fan-out and per-collection prefix checkpoints. Callers
still own renewal. `tenure.Run(ctx)` builds/reconciles the baseline, recovers
history loss and continues on the same streams; `tenure.Refresh(ctx)` awaits an
explicit rebuild. See [refresh](docs/refresh.md), [stream processing](docs/source.md) and
[failure handling and operator repair](docs/errors.md).

The complete engine contract requires MongoDB 8.0, a replica set or mongos,
exclusive ownership of output/internal collections, renewable fenced leases,
and majority-durable transactional updates. It provides eventual consistency;
full refreshes are visible incrementally. Durably dead-lettered documents are
an observable exception to completeness. Tested scope, versions and limits are
in [scenario evidence](docs/conformance.md).

## Local verification

```sh
GOCACHE=/tmp/mdbmv-build go test ./...
GOCACHE=/tmp/mdbmv-build go test -race ./...
GOCACHE=/tmp/mdbmv-build go vet ./...
```

Setup tests run on MongoDB 8.0.32 replica set and mongos, with additional
authenticated and negative fixtures. See [test environment](docs/test-environment.md)
and [scenario evidence](docs/conformance.md). Deployment and scenario evidence is recorded in [conformance](docs/conformance.md).
