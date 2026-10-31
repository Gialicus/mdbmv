# 05: Propagare modifiche lookup con fan-out limitato

**Status:** resolved

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 04.

**What to build:** stream delle lookup e unione delle relazioni per alias ripetuti; enumerazione a blocchi e replay sicuro senza checkpoint anticipati.

**Acceptance criteria:**

- [x] §9; FAN-01..05, incluse capacità 1, query interrotta e modifica concorrente della relazione.

## Comments

2026-10-31: user confirmed `Tenure.RunStreams(ctx)` as public test seam, with real MongoDB output/checkpoint assertions and fault/concurrency barriers. Baseline `245832e`. Docker socket access is denied in this session; integration acceptance remains pending.

## Historical work in progress evidence

Draft commit `9064358` adds `RunStreams`, per-collection guarded checkpoints,
causal bounded lookup enumeration and the first capacity-one integration test.
The first red build proved `RunStreams` absent; after implementation the suite
compiles and non-integration tests pass. MongoDB tests skip without fixture env.
An explicit integration attempt on 2026-10-31 failed during fixture Ping:
`dial tcp 127.0.0.1:27180: connect: operation not permitted`. Docker socket access
also returns permission denied. Neither result is acceptance evidence.

Independent Standards and Spec review identified shared startup acknowledgments,
duplicated opening logic, source-specific shared names, missing public resource
bounds, and incomplete acceptance tests. Code/documentation corrections address
the first four; acceptance coverage and execution remain pending. See
`docs/reviews/ticket05.md`. No FAN conformance is claimed; do not start ticket 06.

## Completion evidence

2026-10-31: Docker/network access succeeded with approved sandbox escalation.
All isolated fixtures were recreated using `scripts/mongodb-test-env.sh start`.
MongoDB replica set and mongos both report **8.0.32**; Go **1.27.3**, driver
**v2.9.2**. Earlier sandbox blocks above are historical and resolved.

Commit `6e5a658` completes the FAN-01..05 integration slices on the confirmed
`Tenure.RunStreams(ctx)` boundary: zero/null/one/many affected sources; bounded
capacity-one enumeration; repeated aliases and overlapping relations; actual
cursor invalidation after a durable first block with requery and unchanged
checkpoint; volatile-worker cancellation/restart before checkpoint; source
relation changes while fan-out is paused, with source progress and convergence.
Lookup drop also stops all workers, marks broken, retains its checkpoint and
leaves the borrowed client usable. Crash simulation discards workers and restarts
the same tenure, rather than killing an OS process.

Full suite with all documented positive, negative, authenticated fixture variables
and `MDBMV_TEST_CAUSAL_LAG=1`: `go test -race -coverprofile=... -json ./...`
**passed**, **86.3% statement coverage**, **151.961s**. Three replica-set branches
for sharding-only scenarios skip intentionally and execute through mongos; no
environment is missing. `go vet`, gofmt, shell syntax and diff checks passed.
Independent Standards + Spec review of baseline `245832e` through `6e5a658`:
**0 outstanding findings on either axis**. See `docs/reviews/ticket05.md`,
`docs/source.md` and `docs/conformance.md`.

Baseline construction, full refresh, dead-letter creation and complete lifecycle
remain tickets 06–08; failover/rolling upgrades remain ticket 09. Ticket 06 is
now eligible. Full-engine conformance is not claimed.
