# 02: Avviare il setup su un deployment compatibile

**Status:** ready-for-agent

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 01.

**What to build:** preflight di tutti i namespace prima delle scritture, inizializzazione atomica e adozione sicura dello stato concorrente; nessun task operativo prima del completamento.

**Acceptance criteria:**

- [ ] §2 e §6; CFG-02..03, IDX-01..02, INIT-01..02; manifest compatibilità e mapping capacità driver verificati.

## Comments

2026-10-29 (environment preparation): sandbox escalation succeeded for Go module download, Docker and Git. Driver v2.9.2 is pinned in go.mod/go.sum and its transitive dependencies are downloaded. Git baseline is f7baa1b on implement/mdbmv-go. Added scripts/mongodb-test-env.sh; provisioned MongoDB 8.0.32 single-node replica set and single-shard cluster through mongos. Existing configuration tests pass. No setup implementation or integration acceptance is claimed. Implementation is awaiting the user confirmation of the public setup test seam required by the tdd skill; status remains ready-for-agent.

2026-10-29: blocker 01 resolved. Execution currently blocked by environment: Go module proxy DNS unavailable, Docker socket access denied, no mongod/mongosh on PATH. Driver capability research is in `docs/driver-capabilities.md`; support manifest targets 8.0 but claims no tested releases. No preflight, database initialization or integration tests implemented.

2026-10-29 (implementation retry): next eligible ticket confirmed as 02. `go mod download -json go.mongodb.org/mongo-driver/v2@v2.9.2` still fails with `lookup proxy.golang.org: no such host`; `docker info --format '{{.ServerVersion}}'` still fails with Docker socket permission denied; no `mongod` or `mongosh` on PATH. `git status --short` reports that the workspace is not a Git repository. No database implementation or acceptance evidence added. Resume requires access to the pinned Go driver and MongoDB test deployments; Git metadata is also needed for the implementation-flow commit. Status remains `ready-for-agent`; acceptance criteria remain unchecked.
