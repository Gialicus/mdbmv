# Ticket 04 review

Scope: the confirmed per-tenure source-processing interface, specification
revision 2, §§8–10, BUF-01/02, SCHED-01, TX-01/02/03, CAUSAL-01 and ERR-01.
Baseline: `0df7325`; initial candidate: `fbee5ca`; corrections: `70a83ef`.
Diff: `git diff 0df7325...HEAD`. Standards and Spec ran in independent read-only
review agents, followed by independent reviews of the corrections. The root
agent exclusively owned integration tests and fixture fault injection.

The user confirmed source-stream processing with real MongoDB output/checkpoint
assertions and internal scheduling/failure seams. Lookup streams/fan-out and
cross-stream fairness remain ticket 05; refresh construction/recovery, document
isolation and complete lifecycle remain tickets 06–08. Full-engine conformance
is not claimed. See [source contract](../source.md).

## Standards

Sources: `AGENTS.md`, `docs/agents/issue-tracker.md`,
`docs/agents/domain.md`, the documented source contract, and the code-review
skill's Fowler smell baseline. No CODING_STANDARDS.md or CONTRIBUTING.md exists.

No documented-standard violations were found. Two maintainability judgments
were resolved:

1. The physical-shard and delayed-snapshot tests duplicated event timestamp
   extraction and first-guard synchronization. Both now use `causalGuardBarrier`
   while keeping their respective fault injection and outcome assertions.
2. Source processing duplicated the manual writer's lease progress mutation.
   `Tenure.markProgress` now serves manual/source batches and checkpoints under
   the same transactional guard and coordinator.

Follow-up review of `70a83ef`: **0 hard violations, 0 outstanding judgments**.
No further material Standards findings.

## Spec

Three findings were reproduced with regression tests and corrected:

1. A delayed terminal error from an old reader could publish broken state through
   `w.current` after same-writer reacquisition. Failure publication now checks
   the captured tenure under the writer mutex; a retired callback cannot mutate
   or revoke a successor. The test delays an actual unauthorized getMore response
   across release/reacquisition and verifies the new tenure remains usable.
2. Explicit reader reopening reset the previous acknowledged-checkpoint time,
   omitting throttle. Scheduling state now belongs to the tenure and survives
   epochs and same-tenure cancel/restart. The test forces getMore failure and
   verifies that another event cannot checkpoint before the throttle expires.
3. Reader recovery counted failures across intervening successful checkpoints.
   A checkpoint progress counter now resets the recovery retry round. The retry
   fault test distinguishes quick progress from an exhausted-round delay.

`TestSourceObsoleteFailureCannotBreakReacquiredTenure`,
`TestSourceReopenPreservesCheckpointThrottle` and
`TestSourceReaderRetryRoundResetsAfterCheckpointProgress` all failed against
`fbee5ca` behavior and passed against the corrections. The entire corrected
source suite with race detection and physical shard pause passed on the replica
set and mongos in 55.183s.

Follow-up review of `70a83ef`: **0 outstanding Spec findings**. No new
correctness issues within the agreed source-processing scope.

## Validation scope

MongoDB 8.0.32, Go 1.27.3, driver v2.9.2. The dedicated cluster has two
single-member shards for the physical causal-pause scenario. A cold restart
verified the updated fixture script; one-second periodic noops keep idle-shard
change-stream watermarks moving during tests. An earlier complete run with the
default ten-second fixture noop interval exceeded the global timeout and is not
counted as a pass. The final complete run and coverage are recorded in
[conformance evidence](../conformance.md).

Total outstanding findings: **Standards 0; Spec 0**.
