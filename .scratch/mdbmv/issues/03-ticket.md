# 03: Materializzare documenti sotto leadership esclusiva

**Status:** resolved

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 02.

**What to build:** acquisizione, rinnovo e perdita del lease; proiezione e cancellazione transazionali protette da fence, con identità BSON lossless e catena causale.

**Acceptance criteria:**

- [x] §5, §7 e §10.1 al confine writer confermato; BSON-01..03, PROJ-01..06, LEASE-01..04, CAUSAL-02. Un vecchio leader non può completare scritture dopo un takeover.

## Comments

2026-10-30: user confirmed the proposed public test seam: per-view writer,
lease tenure with Renew/Release/Apply and lossless BSON IDs plus causal lower
bound. Test-first implementation started from baseline `7428dc8`.

## Evidence

Implemented `NewWriter` / `Acquire` and immutable fenced `Tenure` operations
`Apply`, `Renew`, `Release`. No background engine tasks are launched.
The writer rechecks compatibility before acquisition and serializes local lease
and transaction operations. Server time controls expiry; counters remain BSON
Int64 with durable CounterExhausted on exhaustion. Raw BSON type/body identity
is distinct from MongoDB numeric equality. Current-state source/lookup reads,
output replacement/deletion, dead-letter resolution and progress commit together
under a lease guard, snapshot read concern and majority write concern.
The causal chain includes acquisition, event bounds and prior materialization
commits across session replacement. Unknown commit resolution blocks later work;
an exhausted resolution/renewal uncertainty revokes the tenure.

Commits: `c2adfbe` (implementation), `7ab809c` (review corrections/regressions).
Baseline: `7428dc8`. Independent [Standards + Spec review](../../../../docs/reviews/ticket03.md):
**0 outstanding findings on either axis** after correcting same-writer authority
following a known UUID mismatch and joins through embedded `_id` paths.

2026-10-30, Go 1.27.3, driver v2.9.2, MongoDB **8.0.32** replica set and mongos:
full `go test -race -cover ./...` with all documented positive, negative and
authenticated fixture environment variables **passed**, **84.8% statement coverage**.
`go vet ./...`, gofmt, shell syntax and `git diff --check` passed.
No ticket-03 target was skipped for missing infrastructure; the sharded-input
test intentionally skips its replica-set branch and executes through mongos.

Tests cover BSON-01..03, PROJ-01..06, LEASE-01..04 and CAUSAL-02 at the confirmed
manual writer boundary; see [scenario mapping](../../../../docs/conformance.md).
Additional tests cover actual ranged `_id` sharded source and lookup collections,
9 MiB unselected source/foreign fields, rollback after output insertion,
equivalent-ID dead-letter resolution across origins, reduced batches following
size rejection, counter exhaustion, renewal/commit uncertainty and sticky local
safety failure even when durable broken persistence fails.

The writer borrows the client and owns/ends its sessions and bounded cursors.
Automatic lifecycle/epochs, streams/checkpoints, full refresh and document-failure
isolation/dead-letter creation remain in tickets 04–08; multi-shard/failover and
rolling patches remain ticket 09. Full-engine conformance is not claimed.
See [writer API and limits](../../../../docs/writer.md).
