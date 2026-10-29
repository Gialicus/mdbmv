# Implementation status

Contract: [specification revision 2](../spec.md).

## Environment observed on 2026-10-29

Latest retry: sandbox escalation enabled Go dependency downloads, Docker access,
and Git initialization. The historical restrictions below apply to sandboxed
commands, and are no longer blockers when approved escalation is used.

- Baseline commit: `f7baa1b`, branch `implement/mdbmv-go`.
- Driver `go.mongodb.org/mongo-driver/v2 v2.9.2` pinned and downloaded.
- MongoDB **8.0.32** replica set and single-shard cluster provisioned with
  `bash scripts/mongodb-test-env.sh start`. Both use isolated Docker containers;
  the shard is accessed through mongos. This demonstrates fixture availability,
  not engine conformance. See [test environment](test-environment.md).
- Existing configuration suite: `GOCACHE=/tmp/mdbmv-build go test ./...` passed.

Historical observations before escalation:

- Go: `go1.27.3 darwin/arm64`.
- `git init -b main`: `.git: Operation not permitted`. No Git repository,
  integration branch, worktrees, or commits were created.
- `docker info`: permission denied connecting to the Docker socket.
- `go list -m -json go.mongodb.org/mongo-driver/v2@latest` with writable temporary
  caches: DNS lookup of `proxy.golang.org` failed. No driver downloaded or pinned.
- No `mongod` or `mongosh` executable found on PATH.

## Acceptance boundary

Pure configuration tests can run without MongoDB. Database-backed tickets remain
open. Replica-set, sharded, race/crash, fencing, causal-read, and resume tests
have not run. The implementation is not conformant to the complete specification.

## Resume prerequisites

Provide an environment with writable Git metadata, access to Go modules, and
MongoDB 8.0 replica-set and mongos test deployments (or Docker access to create
them). Continue from the first unresolved ticket in the local tracker; preserve
the specification and completed configuration tests.

## Completed slice

Ticket 01 is resolved. Public configuration validation and canonical fingerprints are implemented with no external dependencies. `go test -race -cover ./...` passes with 93.0% statement coverage; `go vet ./...` passes; gofmt reports no unformatted files. Independent Standards and Spec reviews found one masked test assertion and two maintainability issues; all corrected and verification repeated. No Git comparison was available, so reviews examined the newly created implementation files.

Ticket 02 is next; tickets 02–09 remain unresolved. See [scenario evidence](conformance.md).
