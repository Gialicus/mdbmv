# 02: Avviare il setup su un deployment compatibile

**Status:** resolved

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 01.

**What to build:** preflight di tutti i namespace prima delle scritture, inizializzazione atomica e adozione sicura dello stato concorrente; nessun task operativo prima del completamento.

**Acceptance criteria:**

- [x] §2 e §6 per il setup; CFG-02..03, IDX-01..02, INIT-01..02; manifest compatibilità e mapping capacità driver verificati al confine implementato.

## Evidence

Implemented `Setup(ctx, database, configs)`: whole-set pure validation, read-only
server/topology/FCV/namespace/profile/permission/index/state preflight before
writes, required structure creation, and per-view atomic initialization.
Compatible concurrent initializers adopt complete state; incompatible ones fail
without overwriting tokens or an active lease. UUIDs and strict BSON schema,
positions, and counter types are validated. No engine tasks or streams launch;
the supplied client remains open. Every operation has a finite deadline and
startup infrastructure retries have a bounded jittered round.

Commits: `4b8db10` (implementation), `3ea55ac` (review corrections and evidence).
The baseline is `5d482f4`. Review: [Standards + Spec](../../../../docs/reviews/ticket02.md),
zero unresolved findings on both axes after corrections and regression tests.

2026-10-29, Go 1.27.3, driver v2.9.2, MongoDB 8.0.32 replica set and mongos,
plus authenticated replica set and standalone/MongoDB 7/direct-shard negative
fixtures: full `go test -race -cover ./...` with all documented integration env
variables **passed**, **85.5% statement coverage**. `go vet ./...`, gofmt,
shell syntax and diff checks passed. Tests include 8 concurrent initializers,
real command-monitor concern/deadline/collation assertions, schema corruption,
index conflicts, encrypted join-path metadata, exact positive index definitions,
and an injected failure after inserts proving atomic rollback.

All fixture containers/network were removed and recreated successfully from zero
with `scripts/mongodb-test-env.sh`; authenticated bootstrap also succeeded.
See [scenario report](../../../../docs/conformance.md),
[setup API](../../../../docs/setup.md), and
[test environment](../../../../docs/test-environment.md).

The support allowlist covers the implemented setup boundary on family 8.0.
Full engine materialization, causal chaining, leadership, streams, failover and
rolling-patch acceptance remain with tickets 03–09 and are not claimed here.

## Comments

2026-10-29 (completed): user confirmed the public setup test seam. Earlier environment and confirmation blockers below are historical and have been resolved. Ticket 02 is complete; ticket 03 is now eligible.

2026-10-29 (environment preparation): sandbox escalation succeeded for Go module download, Docker and Git. Driver v2.9.2 is pinned in go.mod/go.sum and its transitive dependencies are downloaded. Git baseline is f7baa1b on implement/mdbmv-go. Added scripts/mongodb-test-env.sh; provisioned MongoDB 8.0.32 single-node replica set and single-shard cluster through mongos. Existing configuration tests pass. No setup implementation or integration acceptance is claimed. Implementation is awaiting the user confirmation of the public setup test seam required by the tdd skill; status remains ready-for-agent.

2026-10-29: blocker 01 resolved. Execution currently blocked by environment: Go module proxy DNS unavailable, Docker socket access denied, no mongod/mongosh on PATH. Driver capability research is in `docs/driver-capabilities.md`; support manifest targets 8.0 but claims no tested releases. No preflight, database initialization or integration tests implemented.

2026-10-29 (implementation retry): next eligible ticket confirmed as 02. `go mod download -json go.mongodb.org/mongo-driver/v2@v2.9.2` still fails with `lookup proxy.golang.org: no such host`; `docker info --format '{{.ServerVersion}}'` still fails with Docker socket permission denied; no `mongod` or `mongosh` on PATH. `git status --short` reports that the workspace is not a Git repository. No database implementation or acceptance evidence added. Resume requires access to the pinned Go driver and MongoDB test deployments; Git metadata is also needed for the implementation-flow commit. Status remains `ready-for-agent`; acceptance criteria remain unchecked.
