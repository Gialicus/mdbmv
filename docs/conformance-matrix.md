# Current specification revision 2 scenario matrix

Verified on **2026-10-31**, implementation **`e0144c4`**. Every required scenario
below passes in the complete uncached race-enabled suite: **485.249s**, **88.6%
statement coverage**, **118 top-level tests / 498 passed cases**. The four
intentional replica-set skips execute through mongos. All 78 distinct top-level
tests named below passed; their names and the 60 scenario IDs were checked
against the Go JSON result and specification. Detailed assertions and historical
per-ticket evidence are in [conformance](conformance.md).

Environment keys (Go 1.27.3 darwin/arm64, driver v2.9.2 throughout):

- U: pure unit/contract tests, no MongoDB.
- R: MongoDB 8.0.32 single-member replica set.
- M: MongoDB 8.0.32 mongos, two single-member shards and one config member.
- E: three-voter replica set, MongoDB 8.0.16 → 8.0.32, actual primary elections
  and rolling patch replacement with concurrent Engine source/lookup writes.
- N: standalone 8.0.32, replica set 7.0.43 and direct-shard 8.0.32 negative fixtures.
- A: authenticated 8.0.32 replica set with restricted permission grants.

Only server family 8.0 is claimed. MongoDB 7.0 is a rejection fixture.
The four replica-set branches of sharding-only tests intentionally skip; their
mongos branches must pass. Missing opt-in deployment/physical-pause environments
are skips, never passing evidence. No other family or sharded-cluster rolling
upgrade is certified. Tests at the Writer/Tenure boundaries remain protocol
proofs; Engine tests additionally verify automatic lifecycle/orchestration.
Crash barriers cancel and join volatile workers; they do not kill OS processes.

| Scenario | Tests | Environment | Result |
| --- | --- | --- | --- |
| CFG-01 | `TestRejectInvalidConfigurations`, `TestSetupValidatesEveryConfigBeforeUsingDatabase` | U + R + M | passed |
| CFG-02 | `TestSetupRejectsIncompatibleLastViewWithoutWrites`, `TestSetupRejectsUnsupportedCollectionProfiles`, `TestSetupRejectsUnsupportedServersBeforeWrites`, `TestSetupEnforcesShardKeysAndAcceptsRangedID`, `TestSetupChecksPermissionsBeforeCreatingAnything`, `TestSetupRejectsEncryptedJoinPathsAndAcceptsOtherEncryptedFields` | R + M + N + A | passed |
| CFG-03 | `TestSetupRejectsCorruptStateBeforeAnyWrites` | R + M | passed |
| CFG-04 | `TestNormalizationEquivalenceAndIndependentCopies`, `TestAppendixCanonicalFixtures` | U | passed |
| CFG-05 | `TestLookupsPreserveOrderAndScopedNames` | U | passed |
| CFG-06 | `TestRejectInvalidConfigurations`, `TestStrictUnicodeAndCanonicalEscaping` | U | passed |
| CFG-07 | `TestLookupsPreserveOrderAndScopedNames`, `TestLookupUnionAndZeroMatches` | U + R + M | passed |
| IDX-01 | `TestSetupCreatesCompleteInitialStateAndRequiredIndexes`, `TestSetupAcceptsCompatibleExistingOptionsAndNonUniqueIndex` | R + M | passed |
| IDX-02 | `TestSetupRejectsIndexConflictsWithoutRepair` | R + M | passed |
| INIT-01 | `TestSetupConcurrentInitializersAdoptOnlyCompatibleState`, `TestSetupFailureRollsBackAllInitialRecords` | R + M | passed |
| INIT-02 | `TestSetupConcurrentInitializersAdoptOnlyCompatibleState` | R + M | passed |
| BSON-01 | `TestWriterPreservesBSONValuesAndCurrentIDRepresentation`, `TestWriterUsesNativeLookupSemanticsAndOriginalPaths` | R + M | passed |
| BSON-02 | `TestWriterPreservesBSONValuesAndCurrentIDRepresentation`, `TestWriterProjectsBaselineAndDeletesAbsentSource` | R + M | passed |
| BSON-03 | `TestWriterPreservesBSONValuesAndCurrentIDRepresentation` | R + M | passed |
| PROJ-01 | `TestWriterProjectsBaselineAndDeletesAbsentSource` | R + M | passed |
| PROJ-02 | `TestWriterUsesNativeLookupSemanticsAndOriginalPaths` | R + M | passed |
| PROJ-03 | `TestWriterUsesNativeLookupSemanticsAndOriginalPaths` | R + M | passed |
| PROJ-04 | `TestWriterUsesNativeLookupSemanticsAndOriginalPaths` | R + M | passed |
| PROJ-05 | `TestWriterUsesNativeLookupSemanticsAndOriginalPaths` | R + M | passed |
| PROJ-06 | `TestWriterPreservesBSONValuesAndCurrentIDRepresentation`, `TestWriterProjectsBaselineAndDeletesAbsentSource` | R + M | passed |
| FAN-01 | `TestLookupChangePropagatesAtCapacityOne`, `TestLookupUnionAndZeroMatches`, `TestLookupInterruptedEnumerationReplaysWithoutEarlyCheckpoint` | R + M | passed |
| FAN-02 | `TestLookupChangePropagatesAtCapacityOne`, `TestLookupInterruptedEnumerationReplaysWithoutEarlyCheckpoint` | R + M | passed |
| FAN-03 | `TestLookupUnionAndZeroMatches` | R + M | passed |
| FAN-04 | `TestLookupInterruptedEnumerationReplaysWithoutEarlyCheckpoint`, `TestLookupCrashAndConcurrentRelationChangesConverge` | R + M | passed |
| FAN-05 | `TestLookupCrashAndConcurrentRelationChangesConverge` | R + M | passed |
| BUF-01 | `TestSourceBufferKeepsLaterGenerationAndCountsBothSlots`, `TestSourceLaterUpdateSurvivesDetachedSnapshot` | U + R + M | passed |
| BUF-02 | `TestSourceBufferCapacityOneWakesOnCheckpointAndCancellation`, `TestSourceCapacityOneProcessesPrefetchedBatchAndTypedIDs`, `TestSourceCancellationWakesFullBufferAndKeepsClientUsable`, `TestSourceReleaseStopsIdleReader` | U + R + M | passed |
| SCHED-01 | `TestSourceSchedulingRespectsThrottleAndDebounceCeiling`, `TestSourceReopenPreservesCheckpointThrottle` | U + R + M | passed |
| CAUSAL-01 | `TestSourceDeliveredEventCausallyBoundsDelayedSnapshot`, `TestSourcePausedShardCannotCompleteCausalPrefix` | R + M (physical pause: M) | passed |
| CAUSAL-02 | `TestWriterTransfersCausalChainAcrossSessions` | R + M | passed |
| LEASE-01 | `TestWriterContendersAcquireOnlyOneTenure` | R + M | passed |
| LEASE-02 | `TestWriterExpiredLeaseCannotStartTransaction` | R + M | passed |
| LEASE-03 | `TestWriterDelayedGuardCannotWriteAfterTakeover`, `TestWriterGuardWriteConflictsWithAcquisition` | R + M | passed |
| LEASE-04 | `TestWriterRenewReleaseAndStaleTenure`, `TestWriterDelayedGuardCannotWriteAfterTakeover` | R + M | passed |
| TX-01 | `TestSourceCrashAfterBatchRetainsPrefixForReplay`, `TestSourceAppliesEventsAndResumesFromDurablePrefix` | R + M | passed |
| TX-02 | `TestWriterUncertainCommitRevokesTenure`, `TestSourceUncertainCheckpointCannotBeOvertaken` | R + M | passed |
| TX-03 | `TestSourceCheckpointConditionalRecovery`, `TestSourceCompatibilityFailureKeepsSpecificError` | R + M | passed |
| ERR-01 | `TestEngineRetriesClosedConnectionsBeyondRound`, `TestSourceRetriesInfrastructureBeyondOneRound` | R + M | passed |
| ERR-02 | `TestDeadLetterOversizedProjectionIsolatedFromHealthyBatch`, `TestDeadLetterStreamPrefixesAndCrossStreamResolution` | R + M | passed |
| ERR-03 | `TestDeadLetterPersistenceFailureKeepsPrefixUncommitted` | R + M | passed |
| ERR-04 | `TestDeadLetterReplayReopensStableEpisodeAndNumericSuccessResolvesAll`, `TestDeadLetterStreamPrefixesAndCrossStreamResolution` | R + M | passed |
| REF-01 | `TestRefreshFirstStartBuildsBaselineWithoutLeadershipPolicy` | R + M | passed |
| REF-02 | `TestRefreshInterruptedPhasesRestartWholeBaseline` | R + M | passed |
| REF-03 | `TestRefreshFullStagingAllowsScanAndFiniteCatchup` | R + M | passed |
| REF-04 | `TestRefreshIdleBoundaryResumesAcrossTakeover` | R + M | passed |
| REF-05 | `TestRefreshFullStagingAllowsScanAndFiniteCatchup` | R + M | passed |
| REF-06 | `TestRefreshHistoryLossRestartsAllStreamGenerations` | R + M | passed |
| REF-07 | `TestRefreshInterruptedPhasesRestartWholeBaseline` | R + M | passed |
| REF-08 | `TestRefreshScansAndReconcilesAcrossBSONTypes` | R + M | passed |
| DDL-01 | `TestDeadLetterDDLRequiresExplicitRepairAndFullBaseline`, `TestSourceEventPolicyDoesNotAcknowledgeUnsafeEvents` | R + M | passed |
| HEALTH-01 | `TestEngineIdleLeaderAndStandbyExpireFailedObservations` | R + M | passed |
| HEALTH-02 | `TestEngineStandbyReportsStallWithoutStealingHealthyLease` | R + M | passed |
| HEALTH-03 | `TestEngineIdleLeaderAndStandbyExpireFailedObservations` | R + M | passed |
| STOP-01 | `TestEngineRunsStopsAndRestartsBorrowedClient`, `TestEngineStopDrainsAcceptedEventsWithoutDebounce`, `TestEngineNormalStopFinishesAcceptedFanoutAndKeepsRenewal`, `TestEngineConcurrentRefreshStopAndRestartAfterDrainDeadline` | R + M | passed |
| STOP-02 | `TestEngineForcedStopDiscardsAcceptedWorkAndReplaysOnRestart`, `TestEngineConcurrentRefreshStopAndRestartAfterDrainDeadline` | R + M | passed |
| STOP-03 | `TestEngineReleaseFailureReportsCleanupFailureAndKeepsClient`, `TestEngineDrainFailureWinsOverReleaseFailure`, `TestEngineRenewalFailureCannotReportSuccessfulDrain` | R + M | passed |
| LIFE-01 | `TestEngineBeforeStartAndInvalidAdmission`, `TestEngineConcurrentStartsShareSuccessfulStartup`, `TestEngineFailedConcurrentStartupIsSharedAndStopWaits`, `TestEngineConcurrentRefreshStopAndRestartAfterDrainDeadline`, `TestEngineRefreshRechecksShutdownAfterWaitingForWriter` | R + M | passed |
| OBS-01 | `TestEngineRunsStopsAndRestartsBorrowedClient`, `TestEngineObserverSaturationCannotBlockCheckpoints` | R + M | passed |
| DEPLOY-01 | `TestEngineConvergesAcrossStepdownAndRollingPatch` | E | passed |
| DEPLOY-02 | `TestEngineShardedInputsConvergeAcrossLeadership`, `TestSourcePausedShardCannotCompleteCausalPrefix`, `TestWriterTransfersCausalChainAcrossSessions`, `TestWriterDelayedGuardCannotWriteAfterTakeover`, `TestSetupEnforcesShardKeysAndAcceptsRangedID` | M | passed |
