# Conformance report

## Final ticket 09 acceptance — 2026-10-31

Specification revision **2**; implementation **`e0144c4`**, baseline **`c655647`**.
All **60 required §16.2 scenarios** pass for the declared MongoDB **8.0** family.
The [current scenario matrix](conformance-matrix.md) maps every ID to tests,
versions/topologies and results. The older sections below preserve per-ticket
history and are superseded by this current evidence.

Complete run, every documented environment enabled:
`go test -count=1 -race -cover -timeout=20m -json ./...` **passed**, **485.249s**,
**88.6% statement coverage**, **118 top-level tests / 498 passed cases**, no races.
Go **1.27.3 darwin/arm64**, driver **v2.9.2**, MongoDB **8.0.32** on the ordinary
replica set and mongos, and a three-voter replica set upgraded from **8.0.16** to
**8.0.32**. The negative-version fixture reports **7.0.43**; it is rejected and
is not a supported release. Authentication, standalone/direct-shard negatives,
physical lookup-shard suspension and actual deployment maintenance were enabled.

The only four skips are the replica-set branches of
`TestEngineShardedInputsConvergeAcrossLeadership`,
`TestSetupEnforcesShardKeysAndAcceptsRangedID`,
`TestSourcePausedShardCannotCompleteCausalPrefix`, and
`TestWriterProjectsShardedSourceAndLookupThroughMongos`. Every corresponding
mongos branch passed. No required environment was missing. All 78 distinct
mapped test names passed, checked against the final Go JSON report.

DEPLOY-01: `TestEngineConvergesAcrossStepdownAndRollingPatch` passed actual
primary stepdown and rolling binary replacement with Engine processing and
concurrent majority-acknowledged source/lookup writes (**37** pairs during
stepdown and **1,356** during upgrade in this run). Output samples do not regress;
after writes stop, source/lookup values converge exactly, readiness recovers and
no dead letters appear. All three members report the target version. The test
also checks the event's causal bound, an unadvanced prefix before application,
bounded stopped lifecycle state and continued use of the borrowed client.
An infrastructure-only `ShutdownCleanupFailed` diagnostic is permitted by §13;
it cannot mask drain failure or unrelated cleanup causes.

ERR-01 additionally passes `TestEngineRetriesClosedConnectionsBeyondRound` on
both topologies: eight real connection closures and a publicly observed Engine
retry-round exhaustion beyond the two-attempt limit, followed by convergence
without dead letters. DEPLOY-02 passes the public Engine through mongos with
ranged `_id` inputs physically on distinct shards, transactional lookups,
majority commits, causal event bounds, numeric-equivalent uniqueness and
increasing fences during leader/standby takeover. Physical shard-pause and
suspended old-transaction tests independently verify causality/fencing.

Independent [Standards and Spec reviews](reviews/ticket09.md) have **0 outstanding
findings each** through `e0144c4`. `go vet`, gofmt, shell syntax, JSON, changed
local Markdown file links, scenario/test declarations and diff checks pass.
[Reproduction and cleanup](deployment-testing.md), [driver mapping](driver-capabilities.md),
[release manifest](supported-releases.json), [resource bounds](source.md),
[refresh visibility](refresh.md), [lifecycle budgets](lifecycle.md), and
[error classification/offline recovery](errors.md) are public documentation.

The tested sharded fixture has two single-member shard sets and one config
member; a whole-sharded-cluster rolling upgrade and other server families are
not claimed. Crash barriers cancel/join volatile workers rather than killing OS
processes. Convergence is eventual; no unconditional TTL performance guarantee
is made. Full refresh visibility is incremental, output/internal collections
are exclusively engine-owned, and durable dead letters remain observable
exceptions to completeness.

## Initial ticket 09 harness snapshot (superseded by final evidence)

At this earlier snapshot, DEPLOY-01/02 remained pending. The
[three-voter harness](deployment-testing.md) passes a clean start, actual primary
stepdown and rolling MongoDB **8.0.16 → 8.0.32** replacement with retained data
volumes and all three final versions checked. Equal-patch replacement is refused.
These are harness smoke checks without an active Engine workload and do not
satisfy either deployment acceptance row.

The existing complete suite, cache disabled and every documented
positive/negative/authenticated/physical causal-shard-pause fixture enabled,
passes: `go test -count=1 -race -cover -json ./...`, **371.646s**, **88.5%
statement coverage**, **115 top-level tests / 490 passed cases**, no races.
MongoDB **8.0.32** replica set/mongos, driver **v2.9.2**, Go **1.27.3 darwin/arm64**.
Three replica-set branches intentionally skip sharding-only assertions, which
execute through mongos. No required existing integration environment was omitted.
The remainder of this report preserves scenario mappings and historical evidence
from tickets 01–08. The initial independent review found no implemented-slice defects and three
incomplete obligations; all are closed by the final evidence above.

## Earlier implementation evidence

Specification revision: 2. Go: 1.27.3 darwin/arm64. MongoDB setup/writer: server 8.0.32, Go driver v2.9.2; replica set and mongos.

Status `not run` is not acceptance evidence. Unit-test mappings are added only after verification.
The initial matrix below preserves the ticket 01–03 snapshot; subsequent
ticket sections record the expanded verified scope. Current lifecycle evidence
is in [ticket 08](#ticket-08-lifecycle-scenarios).

| Scenario | Test / environment | Status |
| --- | --- | --- |
| CFG-01 | TestRejectInvalidConfigurations; TestSetupValidatesEveryConfigBeforeUsingDatabase | pure validation and setup rejection before database use passed; no worker lifecycle implemented |
| CFG-02 | TestSetupRejectsIncompatibleLastViewWithoutWrites; TestSetupRejectsUnsupportedCollectionProfiles; TestSetupRejectsUnsupportedServersBeforeWrites; TestSetupEnforcesShardKeysAndAcceptsRangedID; TestSetupChecksPermissionsBeforeCreatingAnything; TestSetupRejectsEncryptedJoinPathsAndAcceptsOtherEncryptedFields; MongoDB 8.0.32 replica set and mongos unless fixture-specific | setup integration passed; incompatible profiles/topologies/permissions cause no writes |
| CFG-03 | TestSetupRejectsCorruptStateBeforeAnyWrites; MongoDB 8.0.32 replica set and mongos unless fixture-specific | setup integration passed; fingerprint/schema/record/UUID failures cause no writes |
| CFG-04 | TestNormalizationEquivalenceAndIndependentCopies; TestAppendixCanonicalFixtures | unit passed |
| CFG-05 | TestLookupsPreserveOrderAndScopedNames | unit passed after review correction |
| CFG-06 | TestRejectInvalidConfigurations; TestStrictUnicodeAndCanonicalEscaping | unit passed |
| CFG-07 | TestLookupsPreserveOrderAndScopedNames | scoped config unit and TestLookupUnionAndZeroMatches passed |
| IDX-01 | TestSetupCreatesCompleteInitialStateAndRequiredIndexes; TestSetupAcceptsCompatibleExistingOptionsAndNonUniqueIndex; MongoDB 8.0.32 replica set and mongos unless fixture-specific | setup integration passed; automatic _id indexes accepted, required secondary indexes created |
| IDX-02 | TestSetupRejectsIndexConflictsWithoutRepair; MongoDB 8.0.32 replica set and mongos unless fixture-specific | setup integration passed; conflicting name/keys/options/collation left unchanged |
| INIT-01 | TestSetupConcurrentInitializersAdoptOnlyCompatibleState; TestSetupFailureRollsBackAllInitialRecords; MongoDB 8.0.32 replica set and mongos unless fixture-specific | setup integration passed; 8 concurrent initializers, injected failure after inserts rolls back entire record set |
| INIT-02 | TestSetupConcurrentInitializersAdoptOnlyCompatibleState; MongoDB 8.0.32 replica set and mongos unless fixture-specific | setup integration passed; incompatible group rejected, winning state preserved |
| BSON-01 | TestWriterPreservesBSONValuesAndCurrentIDRepresentation; TestWriterUsesNativeLookupSemanticsAndOriginalPaths; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| BSON-02 | TestWriterPreservesBSONValuesAndCurrentIDRepresentation; TestWriterProjectsBaselineAndDeletesAbsentSource; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| BSON-03 | TestWriterPreservesBSONValuesAndCurrentIDRepresentation; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| PROJ-01 | TestWriterProjectsBaselineAndDeletesAbsentSource; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| PROJ-02 | TestWriterUsesNativeLookupSemanticsAndOriginalPaths; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| PROJ-03 | TestWriterUsesNativeLookupSemanticsAndOriginalPaths; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| PROJ-04 | TestWriterUsesNativeLookupSemanticsAndOriginalPaths; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| PROJ-05 | TestWriterUsesNativeLookupSemanticsAndOriginalPaths; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| PROJ-06 | TestWriterPreservesBSONValuesAndCurrentIDRepresentation; TestWriterProjectsBaselineAndDeletesAbsentSource; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| FAN-01 | TestLookupChangePropagatesAtCapacityOne; TestLookupUnionAndZeroMatches; TestLookupInterruptedEnumerationReplaysWithoutEarlyCheckpoint; MongoDB 8.0.32 replica set and mongos | per-tenure stream boundary passed; zero/null/one/many matches; checkpoint withheld until query exhaustion |
| FAN-02 | TestLookupChangePropagatesAtCapacityOne; TestLookupInterruptedEnumerationReplaysWithoutEarlyCheckpoint; MongoDB 8.0.32 replica set and mongos | per-tenure stream boundary passed; capacity 1, bounded query batch, progress across multiple blocks |
| FAN-03 | TestLookupUnionAndZeroMatches; MongoDB 8.0.32 replica set and mongos | per-tenure stream boundary passed; buyer/seller alias union including overlap and second-alias-only match |
| FAN-04 | TestLookupInterruptedEnumerationReplaysWithoutEarlyCheckpoint; TestLookupCrashAndConcurrentRelationChangesConverge; MongoDB 8.0.32 replica set and mongos | per-tenure stream boundary passed; actual cursor kill retries enumeration; cancellation/restart discards volatile state and safely replays; old checkpoint retained |
| FAN-05 | TestLookupCrashAndConcurrentRelationChangesConverge; MongoDB 8.0.32 replica set and mongos | per-tenure stream boundary passed; source moves out of relation and new source enters while lookup query is paused; source writer progresses and both streams converge |
| BUF-01 | TestSourceBufferKeepsLaterGenerationAndCountsBothSlots; TestSourceLaterUpdateSurvivesDetachedSnapshot | source boundary passed; immutable detached generation and later same-ID work |
| BUF-02 | TestSourceBufferCapacityOneWakesOnCheckpointAndCancellation; TestSourceCapacityOneProcessesPrefetchedBatchAndTypedIDs; TestSourceCancellationWakesFullBufferAndKeepsClientUsable; TestSourceReleaseStopsIdleReader | source boundary passed; capacity 1, driver batches 2..4, slot accounting and wake-up |
| SCHED-01 | TestSourceSchedulingRespectsThrottleAndDebounceCeiling; TestSourceReopenPreservesCheckpointThrottle | unit/contract passed; continuous-event debounce ceiling and throttle beyond maxWait |
| CAUSAL-01 | TestSourceDeliveredEventCausallyBoundsDelayedSnapshot; TestSourcePausedShardCannotCompleteCausalPrefix | source boundary passed; event bound on first guard, physical lookup shard pause through mongos, no early output/checkpoint |
| CAUSAL-02 | TestWriterTransfersCausalChainAcrossSessions; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| LEASE-01 | TestWriterContendersAcquireOnlyOneTenure; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| LEASE-02 | TestWriterExpiredLeaseCannotStartTransaction; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| LEASE-03 | TestWriterDelayedGuardCannotWriteAfterTakeover; TestWriterGuardWriteConflictsWithAcquisition; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| LEASE-04 | TestWriterRenewReleaseAndStaleTenure; TestWriterDelayedGuardCannotWriteAfterTakeover; MongoDB 8.0.32 replica set and mongos | writer-boundary integration passed; engine orchestration remains pending |
| TX-01 | TestSourceCrashAfterBatchRetainsPrefixForReplay; TestSourceAppliesEventsAndResumesFromDurablePrefix | source boundary passed; cancellation between batches preserves old token and replays safely |
| TX-02 | TestWriterUncertainCommitRevokesTenure; TestSourceUncertainCheckpointCannotBeOvertaken | writer/source boundaries passed; actual commit with uncertain acknowledgement, no later work |
| TX-03 | TestSourceCheckpointConditionalRecovery; TestSourceCompatibilityFailureKeepsSpecificError | source boundary passed; own commitId adoption, different revision/new generation reopen, missing record StateMismatch without recreation |
| ERR-01 | TestSourceRetriesInfrastructureBeyondOneRound; TestSourceClassificationUsesLabelsAndStableCodes; TestSourceReaderRetryRoundResetsAfterCheckpointProgress | source boundary passed; repeated server timeouts exceed retry round without dropping prefix/dead-lettering; failover remains ticket 09 |
| ERR-02 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| ERR-03 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| ERR-04 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| REF-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| REF-02 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| REF-03 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| REF-04 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| REF-05 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| REF-06 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| REF-07 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| REF-08 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| DDL-01 | TestSourceNamespaceDropIsBrokenWithoutCheckpoint; TestSourceEventPolicyDoesNotAcknowledgeUnsafeEvents | source boundary passed; source and lookup drop broken with old token, unsafe event policy contract tests; lookup: TestLookupDropStopsAllStreamsWithoutCheckpoint |
| HEALTH-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| HEALTH-02 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| HEALTH-03 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| STOP-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| STOP-02 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| STOP-03 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| LIFE-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| OBS-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| DEPLOY-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| DEPLOY-02 | Pending later-ticket implementation; environments available, scenario not executed | not run |

## Unit verification

`GOCACHE=/tmp/mdbmv-build go test -race -cover ./...`: passed, 93.0% statements. `GOCACHE=/tmp/mdbmv-build go vet ./...`: passed. gofmt clean. Configuration golden fixtures are independent normative literals from Appendix A. Reviewed localField and mapped-field assertions independently change one input at a time.

## Setup verification scope

The setup scenarios above run against 8.0.32 replica set and mongos; authentication
is additionally exercised on a separate replica set. Negative fixtures cover
standalone, MongoDB 7, and direct shard connections. Ranged `_id` sharding is
accepted; hashed/compound/other keys and sharded outputs are rejected.
`TestSetupUsesFiniteOperationsAndTransactionConcerns` asserts deadlines, snapshot
transaction starts, majority commits, explicit simple collation, and absence of
per-command transaction write concern on monitored driver commands.
`TestSetupRetriesInfrastructureFailureAndHonorsCancellation` injects a transient
metadata error and checks canceled setup. Setup opens no streams or engine tasks.

These are setup-boundary results, not public lifecycle or full-engine acceptance.
Ticket 03 adds causal transaction chaining and fencing at the manually driven
writer boundary. Stream tokens, complete refresh, automatic lifecycle, failover
and rolling patches remain unimplemented/unverified. The manifest's 8.0
allowlist covers setup and the writer boundary only. Integration commands and cleanup are in
[test-environment.md](test-environment.md).

## Final ticket 02 verification

2026-10-29: full suite with all three documented integration environment
variables enabled, `GOCACHE=/tmp/mdbmv-build go test -race -cover ./...`:
**passed**, **85.5% statement coverage**. `go vet ./...`, gofmt, shell syntax,
and `git diff --check`: passed. The full suite includes the existing configuration
fixtures; no target setup scenario was skipped for lack of infrastructure.
`TestSetupEnforcesShardKeysAndAcceptsRangedID` intentionally skips its replica-set
branch and executes all sharding cases through mongos.

Independent [Standards and Spec reviews](reviews/ticket02.md) have zero unresolved
findings after regression tests and corrections. The setup support manifest
records the tested 8.0.32 deployments and driver v2.9.2. This does not extend
acceptance to the later-ticket scenarios marked `not run` above.

## Ticket 03 verification scope

Tests above exercise the confirmed `NewWriter` / `Acquire` / tenure
`Apply`, `Renew`, `Release` boundary, with no engine background workers.
`TestWriterProjectsShardedSourceAndLookupThroughMongos` additionally passes with
both inputs actually sharded on ranged `_id`; its replica-set branch intentionally
skips. This does not certify multi-shard/failover/rolling-patch workloads.

`TestWriterRollsBackOutputAndDeadLetterResolutionTogether` injects a failure after
output insertion and before resolution: neither partial output nor a guard
increment/resolution survives. Equivalent numeric IDs resolve failures across
origins. `TestWriterAvoidsIntermediateDocumentAmplification` uses 9 MiB unused
fields on both source and lookup. `TestWriterReducesBatchWhenServerLimitRejectsTransaction`
forces BSON size rejection and verifies two smaller committed transactions.
`TestWriterCounterExhaustionFailsClosed` verifies durable CounterExhausted for
both fence and guardSeq, retaining the maximum Int64 value.

Fencing tests use command-monitor barriers before the old guard and after its
lease write. They verify that a delayed guard fails after takeover and that an
already guarded transaction conflicts with acquisition until settled. An admitted
transaction may finish after expiry before takeover, as §7.2 permits.

`TestWriterUncertainCommitRevokesTenure` injects write-concern uncertainty after
actual commit: unresolved acknowledgement revokes the tenure and rejects later
batches/renewal. `TestWriterRenewalFailureRevokesTenure` verifies the same local
revocation after renewal failure. Checkpoint ambiguity/replay remains ticket 04;
dead-letter creation/isolation and full broken-state handling remain ticket 07.
`TestWriterRechecksCompatibilityWithoutModifyingActiveHolder` covers mismatched
configuration and changed input UUIDs at acquisition.

The materialization causal test monitors `afterClusterTime` on the first guard
of each transaction and compares it with acquisition, required source/lookup
operation times, and prior commits across session replacement. It is not a
lagging-replica or failover test (CAUSAL-01 and DEPLOY-01 remain pending).

Review regressions `TestWriterJoinsThroughEmbeddedSourceID` and
`TestWriterDetectedUUIDMismatchStopsExistingTenure` pass on both topologies.
The latter covers successful and failed persistence of a detected UUID mismatch:
existing tenure output is blocked in both cases, and known local broken state
cannot be cleared by shared state or reacquisition.

## Final ticket 03 verification

2026-10-30: full `go test -race -cover ./...` with all positive, negative and
authenticated fixture environment variables enabled **passed**, **84.8% statement
coverage** after review corrections. Go 1.27.3, driver v2.9.2, MongoDB 8.0.32 on
replica set and mongos (versions checked on both). `go vet ./...`, gofmt, shell
syntax and `git diff --check` passed. No writer target was skipped for missing
infrastructure; the sharded-input test runs through mongos and intentionally
skips its replica-set branch. [Independent review](reviews/ticket03.md):
Standards 0 outstanding; Spec 0 outstanding. Implementation commits: `c2adfbe`,
`7ab809c`; baseline `7428dc8`.

## Ticket 04 verification scope

The user confirmed a per-tenure source-processing seam. `RunSource` requires an
already complete baseline and the caller's renewal/lifecycle policy. Tests
establish only an empty-source baseline at a majority-acknowledged operation-time
boundary; they do not implement or certify the refresh protocol in ticket 06.
Lookup fan-out, cross-stream fairness and complete lifecycle remain tickets 05–08.

Source integration runs on MongoDB 8.0.32 replica set and mongos, Go 1.27.3,
Go driver v2.9.2. Fault tests use command-monitor barriers and real failCommand
failpoints. Crash points use cancellation and replay after a committed
intermediate batch. Checkpoint tests force a stale conditional request, then
assert own-commit adoption, revision/generation reopening and missing-state
failure. The unknown-checkpoint test executes the real commit but replaces its
acknowledgement with repeated write-concern uncertainty; later work is rejected.

The physical CAUSAL-01 test uses a second single-member shard. The source event
is delivered before the lookup shard is suspended. The test checks that the
transaction's first guard carries at least that event's `clusterTime`, then
blocks a real lookup read, verifies the prefix remains uncommitted, unpauses,
and checks convergence. This is not a failover or rolling-upgrade test. The
replica-set branch intentionally skips; the mongos branch executes when
`MDBMV_TEST_CAUSAL_LAG=1`. See [fixture instructions](test-environment.md).

Review regressions cover a late failed reader response held across release and
same-writer reacquisition (`TestSourceObsoleteFailureCannotBreakReacquiredTenure`),
reader reopening before throttle expires (`TestSourceReopenPreservesCheckpointThrottle`),
and an infrastructure retry round interrupted by successful checkpoint progress
(`TestSourceReaderRetryRoundResetsAfterCheckpointProgress`). All three pass in the final complete verification.

## Final ticket 04 verification

2026-10-30, corrected candidate `70a83ef`: full `go test -race` with coverage
profiling, all documented positive/negative/authenticated fixture variables and
`MDBMV_TEST_CAUSAL_LAG=1` **passed** in **122.339s**, **86.2% statement coverage**.
Go 1.27.3, driver v2.9.2 and MongoDB 8.0.32 on the replica set and mongos were
verified. `go vet ./...`, gofmt, shell syntax and `git diff --check` passed.
No required ticket-04 target was skipped for missing infrastructure. The three
intentional skips are the replica-set branches of the setup shard-key test,
physical causal-shard test and writer sharded-input test; all execute through
mongos. [Independent review](reviews/ticket04.md): Standards 0 outstanding;
Spec 0 outstanding. Implementation commits: `fbee5ca`, `70a83ef`.

The dedicated fixture containers/network are removed after verification. Other
Docker services are unaffected. Full engine conformance remains pending.

## Ticket 05 verification

2026-10-31, Go 1.27.3, MongoDB driver v2.9.2, MongoDB **8.0.32** replica set
and two-shard cluster through mongos. Full suite with all documented positive,
negative and authenticated variables plus `MDBMV_TEST_CAUSAL_LAG=1`:
`go test -race -coverprofile=... -json ./...` **passed**, **151.961s**,
**86.3% statement coverage**. `go vet`, gofmt, shell syntax and diff checks passed.
Three sharding-specific replica-set branches intentionally skip and execute on
mongos. Every target fixture was available.

FAN-01..05 pass at `Tenure.RunStreams(ctx)`, including a killed enumeration
cursor after the first durable block, unchanged checkpoint before exhaustion,
requery, cancellation/restart replay and source relation changes during fan-out.
Crash simulation loses all volatile workers and restarts the same tenure; it is
not OS process termination. Lookup DDL also stops all streams without passing
the drop token. See [stream limits](source.md) and the independent
[Standards + Spec review](reviews/ticket05.md): zero outstanding findings.

The dedicated fixture containers/network were removed after validation; unrelated
Docker services were left running. Baseline/full refresh, document dead letters,
complete lifecycle, failover and rolling upgrades remain tickets 06–09.


## Ticket 06 scenario mapping

Boundary: `Tenure.Run(ctx)` / `Tenure.Refresh(ctx)`, confirmed by the user.
Environment: Go 1.27.3, Go driver v2.9.2, MongoDB 8.0.32 replica set and
mongos. Each listed scenario executes on both deployments.

| Scenario | Integration evidence |
| --- | --- |
| REF-01 mandatory initial baseline | `TestRefreshFirstStartBuildsBaselineWithoutLeadershipPolicy` |
| REF-02 interruption at preparing/scanning/reconciling/catchingUp/completion and between batch commits | `TestRefreshInterruptedPhasesRestartWholeBaseline` |
| REF-03 concurrent source/lookup changes during scan and reconciliation; insertion behind the scan; same cursors after completion | `TestRefreshFullStagingAllowsScanAndFiniteCatchup` |
| REF-04 idle timestamp boundary survives takeover and covers writes with no reader | `TestRefreshIdleBoundaryResumesAcrossTakeover` |
| REF-05 full capacity-one staging, continuous source traffic and finite catch-up; bypass scheduling delay | `TestRefreshFullStagingAllowsScanAndFiniteCatchup` |
| REF-06 history loss at source/lookup opening and during active processing resets all stream generations | `TestRefreshHistoryLossRestartsAllStreamGenerations` |
| REF-07 acquisition preserves partial refresh; takeover policy false still restarts it | `TestRefreshInterruptedPhasesRestartWholeBaseline` |
| REF-08 source/output scans across BSON types, including null | `TestRefreshScansAndReconcilesAcrossBSONTypes` |
| Default takeover policy and explicit refresh serialization | `TestRefreshDefaultTakeoverRebuildsCompletedBaseline`, `TestRefreshConcurrentRequestsEachComplete` |
| Refresh retry budget, automatic recovery after call failure, catch-up failures | `TestRefreshRetriesInfrastructureBeforeFailingCall`, `TestRefreshExhaustedCallSchedulesAutomaticAttempt`, `TestRefreshCatchupFailureUsesRefreshRetryBudget` |
| Phase reservation, renewal/readiness, lease loss and counter exhaustion | `TestRefreshRejectsExternalMaterializationDuringScan`, `TestRefreshLeaseLossStopsScanAndKeepsRecoveryMarker`, `TestRefreshCounterExhaustionFailsClosed` |
| Caller stops waiting; Run retains rebuild ownership | `TestRefreshCanceledWaiterReportsFailureAndRunFinishesRebuild` |
| Safety errors survive refresh admission, concurrent query errors and cancellation | `TestRefreshRequestCannotDiscardRetiredTerminalFailure`, `TestRefreshQueryFailureCannotHideReaderSafetyFailure`, `TestRefreshCancellationCannotDiscardTerminalFailure` |
| Observed namespace DDL during scan stops the view | `TestRefreshObservedDDLBreaksDuringScan` |

All targeted cases above pass with the race detector. Complete-suite and final
correction verification are recorded below. See [refresh limits](refresh.md)
and [independent review](reviews/ticket06.md). Document isolation, lifecycle and
full deployment conformance remain tickets 07–09.


## Ticket 06 verification

2026-10-31: complete suite on candidate `9530d22`, with every documented
positive/negative/authenticated fixture and `MDBMV_TEST_CAUSAL_LAG=1`:
`go test -race -coverprofile=... -json ./...` **passed**, **240.567s**,
**87.2% statement coverage**. The only three skips are the replica-set branches
of sharding-only tests; each executes through mongos. No fixture was missing.

The final isolated counter-admission cancellation correction `3d02f20` was then
verified with the real replica-set/mongos race suite covering counter exhaustion,
terminal errors across refresh requests, concurrent query failures and caller
cancellation: **passed**, **10.370s**, no skips. This targeted run follows the
complete suite; it is not represented as a second full-suite run on `3d02f20`.
Both independent review axes inspected the final correction and report **zero
outstanding findings**. `go vet`, gofmt, shell syntax and diff checks pass on the
final code.

Versions were verified directly: Go **1.27.3** darwin/arm64, driver **v2.9.2**,
MongoDB **8.0.32** for both replica set and mongos. Earlier candidates exposed
and corrected terminal-error loss and a takeover-test synchronization assumption;
the results above apply to the corrected candidates, rather than those earlier
runs. The dedicated fixture containers/network are removed after validation;
unrelated Docker services remain untouched.

## Ticket 07 scenario mapping

Contract: §12 and Appendix B; baseline `1366429`, corrected runtime `8a2b377`,
projection-monitor assertion correction `803fedb`, orphan reconciliation
correction `0fe1bf3`. All scenarios exercise the
user-confirmed processing boundaries with real MongoDB except the pure BSON
hash fixtures.

| Scenario | Test |
| --- | --- |
| ERR-01 infrastructure failures across retry rounds | `TestSourceRetriesInfrastructureBeyondOneRound` |
| ERR-02 isolate oversized projection, retain old output, apply healthy peers | `TestDeadLetterOversizedProjectionIsolatedFromHealthyBatch` |
| ERR-02 stream prefix and cross-stream recovery | `TestDeadLetterStreamPrefixesAndCrossStreamResolution` |
| ERR-03 failed dead-letter transaction cannot advance prefix; retry retains isolated decision | `TestDeadLetterPersistenceFailureKeepsPrefixUncommitted` |
| ERR-04 stable replay, non-inflating attempts, reopening, numeric-equivalent success/deletion | `TestDeadLetterReplayReopensStableEpisodeAndNumericSuccessResolvesAll` |
| ERR-04 originating source/lookup records resolved by successful lookup fan-out | `TestDeadLetterStreamPrefixesAndCrossStreamResolution` |
| Appendix B exact raw BSON episode hashes | `TestFailureEpisodeAppendixB` |
| Retry labels override codes; unknown/unattributed failures never poison IDs | `TestDeadLetterLabelsAndUnattributedFailuresNeverPoison` |
| Internal DuplicateKey, InvalidBSON and oversize break the view and block restart | `TestDeadLetterInternalCorruptionBreaksAndSurvivesRestart` |
| Refresh may finish with isolated dead letters and subsequently resolve them | `TestDeadLetterRefreshCompletesAndRetriesFailedIDs` |
| Refresh resolves a deleted failed source ID even when no old output exists | `TestDeadLetterRefreshResolvesDeletedSourceWithoutPreviousOutput` |
| DDL-01 source/lookup drop and rename; no checkpoint through event; offline repair and new baseline | `TestDeadLetterDDLRequiresExplicitRepairAndFullBaseline` |

The implementation conservatively has no current server-code mapping that safely
establishes UnknownDocument. It does not claim synthetic poisonRetries coverage;
unfamiliar errors remain infrastructure. See [error-code mapping and exact
maintenance operations](errors.md) and [independent review](reviews/ticket07.md).


## Ticket 07 verification

2026-10-31, final runtime/test candidate `0fe1bf3`:
`go test -race -coverprofile=... -json ./...` with every documented fixture
variable and `MDBMV_TEST_CAUSAL_LAG=1`: **passed**, **306.578s**, **87.9%
statement coverage**, **98 top-level tests / 441 passed cases**, no data races.
Only the three replica-set branches of sharding-only scenarios skip; each
corresponding mongos branch passes. No deployment fixture is missing.

Versions: Go **1.27.3** darwin/arm64, driver **v2.9.2**, MongoDB **8.0.32**
replica set and mongos (both binary versions confirmed during this run).
`go vet`, gofmt, shell syntax, Markdown local-link and diff checks pass.
Independent Standards and Spec re-review through `0fe1bf3`: **0 outstanding
findings on either axis**. Final evidence follows the attribution/bounded-retry
correction and the separately reproduced orphaned-dead-letter refresh defect;
it is not evidence from an earlier candidate. Dedicated fixture containers and
network are removed after validation; unrelated Docker services are untouched.


## Ticket 08 lifecycle scenarios

The public Engine API and observer boundaries were confirmed before writing
new tests. The final isolated suite on `f979810` passed with the race detector:
**372.942s, 88.4% coverage, 115 top-level tests / 490 passed cases**, no races.
Independent Standards and Spec review has **0 outstanding findings each**.
All cases below run on the dedicated MongoDB 8.0.32 replica set and mongos;
fixture absence is a skip, never acceptance evidence.

| Scenario | Public-boundary test / observation |
| --- | --- |
| LIFE-01 | `TestEngineBeforeStartAndInvalidAdmission`, `TestEngineConcurrentStartsShareSuccessfulStartup`, `TestEngineFailedConcurrentStartupIsSharedAndStopWaits`, `TestEngineConcurrentRefreshStopAndRestartAfterDrainDeadline`: argument validation, shared startup result/failure, stop waiting startup, refresh serialization and stop admission, fresh lifecycle after failure. `TestEngineCanceledRefreshWaiterCannotAdmitQueuedRefreshDuringStop` verifies a canceled caller does not allow its queued successor through shutdown. `TestEngineRefreshRechecksShutdownAfterWaitingForWriter` checks shutdown priority after a writer-lock wait. |
| STOP-01 | `TestEngineRunsStopsAndRestartsBorrowedClient`, `TestEngineStopDrainsAcceptedEventsWithoutDebounce`, `TestEngineNormalStopFinishesAcceptedFanoutAndKeepsRenewal`: idle/accepted-buffer/fan-out drain, continued heartbeat, closed streams and usable client. Single-event staging bounds resident intake to one event per stream. |
| STOP-02 | `TestEngineForcedStopDiscardsAcceptedWorkAndReplaysOnRestart`, `TestEngineConcurrentRefreshStopAndRestartAfterDrainDeadline`: discarded event stays uncheckpointed; new instance and baseline/replay recover it; failed drain permits immediate restart. |
| STOP-03 | `TestEngineReleaseFailureReportsCleanupFailureAndKeepsClient`, `TestEngineDrainFailureWinsOverReleaseFailure`, `TestEngineRenewalFailureCannotReportSuccessfulDrain`: failed conditional release, shared cleanup budget, error precedence and successful subsequent stop no-op. |
| HEALTH-01, HEALTH-03 | `TestEngineIdleLeaderAndStandbyExpireFailedObservations`: idle readiness past stall threshold; database observation barrier expires cached readiness on both roles, nonblocking snapshots, recovery on fresh observation. |
| HEALTH-02 | `TestEngineStandbyReportsStallWithoutStealingHealthyLease`: external holder fixture has fresh renewal, runnable flags and old server-time progress; standby exposes stall and stays NotLeader without altering holder/fence, then recovers idle health. `TestEngineLocalSafetyCannotBeHiddenByReadyRemoteHolder` holds the next observation after an index conflict and verifies sticky broken health/admission immediately. |
| OBS-01 | `TestEngineRunsStopsAndRestartsBorrowedClient` (panicking sink), `TestEngineObserverSaturationCannotBlockCheckpoints` (held sink and 140 committed events overflow the bounded 128-event queue): checkpoint correctness and health stay independent. |

See [lifecycle API](lifecycle.md) for timeout/context, ownership, snapshot,
freshness, resource bounds and metric semantics. Elections and rolling patch
upgrades remain ticket 09; these tests do not claim those environments.
