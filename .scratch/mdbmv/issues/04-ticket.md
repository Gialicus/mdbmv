# 04: Applicare notifiche della sorgente e riprendere senza perdere prefissi

**Status:** resolved

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 03.

**What to build:** change stream sorgente con buffer limitato, generazioni e scheduling; checkpoint solo dopo il completamento del prefisso; gestione degli esiti di commit incerti.

**Acceptance criteria:**

- [x] §8..10 al confine sorgente concordato; BUF-01..02, SCHED-01, TX-01..03, CAUSAL-01, ERR-01. Test con capacità minima e crash tra batch.

## Comments

2026-10-30: user confirmed the per-tenure source-processing test seam, including
real MongoDB output/checkpoint assertions and internal scheduling/failure barriers.
Baseline: `0df7325`. Implementation uses test-first slices; fan-out, baseline
construction and complete lifecycle remain tickets 05, 06 and 08.

## Evidence

Commits: `fbee5ca` (implementation), `70a83ef` (review corrections).
Baseline: `0df7325`. Independent [Standards + Spec review](../../../../docs/reviews/ticket04.md):
**0 outstanding findings on either axis** after regression tests and corrections.

`Tenure.RunSource(ctx)` opens from the exact durable source timestamp/token,
retains bounded pending/detached generations and driver prefetch, applies current
state in fenced causally ordered batches, and checkpoints only the completed
prefix. Conditional checkpoint retries adopt their own commitId, reopen on a new
revision/generation and fail StateMismatch on missing records without recreation.
Unknown commit exhaustion revokes the tenure; later work cannot overtake it.
Infrastructure retries retain unfinished work across retry rounds. Cancellation,
release and local loss join the reader and wake capacity/scheduling waits.

Review regressions reproduced and fixed obsolete reader failures mutating a new
tenure, throttle bypass on reopen and recovery rounds ignoring successful
checkpoint progress. Shared causal test synchronization and transactional progress
updates resolve both maintainability judgments.

2026-10-30: Go 1.27.3, driver v2.9.2, MongoDB **8.0.32** replica set and a two-shard
cluster through mongos. Full `go test -race` with coverage profiling, all positive,
negative and authenticated fixture variables plus `MDBMV_TEST_CAUSAL_LAG=1`
**passed**, **86.2% statement coverage**, 122.339s. `go vet`, gofmt, shell syntax
and `git diff --check` passed. Three topology-specific replica-set branches skip
intentionally and execute through mongos; no target environment is missing.

CAUSAL-01 pauses the actual lookup shard after delivery of a source event, checks
the guard's event causal lower bound and no output/checkpoint during the failed
lookup read, then unpauses and verifies convergence. The updated fixture script
was verified from a cold start, with one-second periodic noops on its dedicated
shards. The earlier run with default noop timing exceeded its global timeout and
is not counted as a pass. See [scenario mapping](../../../../docs/conformance.md).

This is the confirmed per-tenure source seam: callers still own renewal and
acquisition refresh policy, and a complete baseline is required. Lookup streams,
fan-out and cross-stream fairness remain ticket 05; baseline construction and
whole-view recovery remain 06; document isolation/dead-letter creation and full
lifecycle remain 07–08; failover/rolling-upgrade evidence remains 09. Full-engine
conformance is not claimed. See [source contract](../../../../docs/source.md).
