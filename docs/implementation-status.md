# Implementation status

Contract: [specification revision 2](../spec.md).

Configuration validation and canonical fingerprints (ticket 01) are implemented.
Ticket 02 is resolved and adds the public `Setup(ctx, database, configs)` API for deployment and
namespace preflight, required indexes, durable compatibility checks, and atomic
initialization. It does not start workers or materialize documents. Tickets
03–09 remain pending; full engine conformance is not claimed.

## Verified environment

- Go `go1.27.3 darwin/arm64`, driver `go.mongodb.org/mongo-driver/v2 v2.9.2`.
- MongoDB **8.0.32**: single-node replica set, authenticated replica set,
  and single-shard cluster through mongos.
- Negative fixtures: standalone, MongoDB 7 replica set, direct shard connection.
- Reproducible lifecycle: `bash scripts/mongodb-test-env.sh start|stop`.
- Git branch `implement/mdbmv-go`; baseline before ticket 02 implementation is
  `5d482f4`. Earlier sandbox restrictions were overcome with escalation.

See [setup contract](setup.md), [test environment](test-environment.md), and
[scenario evidence](conformance.md) for verification commands and scope.

## Ticket 02 verification

Full suite including replica-set, mongos, authenticated and negative fixtures:
`go test -race -cover ./...` passed, **85.5% statement coverage**. `go vet`,
gofmt, shell syntax and diff checks passed. Independent Standards and Spec
reviews have zero unresolved findings. See [review](reviews/ticket02.md).
