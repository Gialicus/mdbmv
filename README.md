# mdbmv

Go implementation in progress of the MongoDB current-state materialized-view
engine specified in [spec.md](spec.md), revision 2.

The approved plan is in [implementation-proposal.md](implementation-proposal.md).
Implementation tickets live in [.scratch/mdbmv/issues](.scratch/mdbmv/issues).
Ticket status and test evidence, rather than this plan, determine completion.

## Current scope

The first implementation slice covers configuration validation, normalization,
and canonical fingerprints. The database engine is not yet implemented and this
package does not currently materialize views.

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
exposes the exact fingerprint payload bytes. Database namespace byte limits and
deployment compatibility belong to the unimplemented database preflight.

The complete engine contract requires MongoDB 8.0, a replica set or mongos,
exclusive ownership of output/internal collections, renewable fenced leases,
and majority-durable transactional updates. It provides eventual consistency;
full refreshes are visible incrementally. Durably dead-lettered documents are
an observable exception to completeness. These are the target guarantees, not
claims about the current implementation.

## Local verification

```sh
GOCACHE=/tmp/mdbmv-build go test ./...
GOCACHE=/tmp/mdbmv-build go test -race ./...
GOCACHE=/tmp/mdbmv-build go vet ./...
```

Real replica-set and sharded integration tests are required before claiming
conformance. No MongoDB server has been tested in this workspace.
