# Ticket 08 review

Baseline: `63ad390`. Implementation: `35335df`; corrections: `624698d`,
`5ee14ad`, `44bf01a`, `3cb45e8`, `f979810`. Independent Standards and Spec reviewers examined the
complete baseline diff and rechecked each correction. The user confirmed
Engine.Start/Stop/RefreshFullView/Health, observer delivery, real MongoDB
assertions and concurrency/fault barriers before tests were written.

## Standards

**0 documented-standard violations; 0 outstanding material heuristic findings.**

The original renewal-failure branch discarded the Run result and could report
successful shutdown after abandoning accepted work. It now preserves failure
when stopping, and serializes publication/removal of the tenure with the start
of shutdown. A real database regression returned nil on both deployments before
the correction and passes afterward with the race detector.

Source retry waits now use the same runtimeRetry helper as refresh retries,
removing duplicated mode/progress accounting. Writer remains the source of
sticky safety state. Runtime locks protect short cached metadata updates;
stopMu serializes stop signaling with tenure retirement, with database calls,
Run joining and writer-lock waits outside that mutex. The review found no
remaining lock-order inversion.

## Spec

**0 outstanding material findings.**

Forced stop freezes intake and cancels tasks without emitting the drain signal
or bypassing debounce. Normal stop alone requests drain and retains renewal.
Queued refresh sends listen for shutdown; the receiving coordinator rechecks
shutdown, local sticky failure and leadership before admission. Shutdown is
checked again after waiting for writer.mu. A canceled caller cannot let its
queued successor start another rebuild during shutdown or bypass leadership
revalidation. Standalone Tenure API error behavior is preserved.

Writer.setBroken publishes known local safety immediately to the nonblocking
health cache. A healthy remote sample cannot hide it. Public refresh checks
broken state before absence of a local tenure. The index-conflict regression
holds the next server observation and verifies broken health and BrokenView
admission without waiting for another acquisition round.

The start-of-stop/renewal-result race is closed by stopMu: failure publication
and tenure removal cannot straddle stop signaling. Normal drain reports
ShutdownFlushFailed instead of a false success; cleanup errors remain attached,
and forced stop skips drain classification.

## Validation

Final evidence is recorded in [implementation status](../implementation-status.md)
and [scenario mapping](../conformance.md). Tests exercise idle/accepted-buffer/
fan-out/refresh shutdown, new instances and durable replay, shared lifecycle
results, deadline and release failures, idle and stale health, stalled-holder
observations without takeover, independent health snapshots, observer panics and
queue saturation. Driver/server versions, complete suite outcome and coverage
are recorded with the ticket's completion evidence.

An early full-suite snapshot had a MongoDB mongos database-drop cleanup timeout;
it is not passing evidence. The isolated corrected suite on `624698d` passed
in 385.706s with 88.5% statement coverage. The writer-wait regression initially
depended on a deployment-command ordinal,
which mongos setup retries invalidated. It now arms explicitly after Start and
passes three consecutive runs on each topology with the race detector
(4.267s), without depending on the number of preflight calls.

The final suite on `f979810` includes all subsequent admission/retirement
corrections and that regression: **passed**, **372.942s**, **88.4% statement
coverage**, **115 top-level tests / 490 passed cases**, no races. Actual MongoDB
8.0.32 replica set and mongos, Go 1.27.3, driver v2.9.2; all documented
positive/negative/authenticated fixtures and physical causal-shard pause enabled.
Three sharding-only replica-set branches skip intentionally and execute through
mongos. Static and changed documentation-link checks pass.
Elections and rolling patch upgrades remain ticket 09.
