# Current specification revision 2 scenario matrix

Candidate mapping for ticket 09; final complete-suite evidence is pending.
Every scenario below must pass before release conformance is claimed. Historical
per-ticket evidence and detailed assertions are in [conformance](conformance.md).

Environment keys (Go 1.27.3 darwin/arm64, driver v2.9.2 throughout):

- U: pure unit/contract tests, no MongoDB.
- R: MongoDB 8.0.32 single-member replica set.
- M: MongoDB 8.0.32 mongos, two single-member shards and one config member.
- E: three-voter replica set, MongoDB 8.0.16 → 8.0.32, actual primary elections
  and rolling patch replacement with concurrent Engine source/lookup writes.
- N: standalone 8.0.32, replica set 7.0 and direct-shard 8.0.32 negative fixtures.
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
| CFG-01 | `TestRejectInvalidConfigurations`, `TestSetupValidatesEveryConfigBeforeUsingDatabase` | U + R + M | pending final run |
| CFG-02 | `TestSetupRejectsIncompatibleLastViewWithoutWrites`, `TestSetupRejectsUnsupportedCollectionProfiles`, `TestSetupRejectsUnsupportedServersBeforeWrites`, `TestSetupEnforcesShardKeysAndAcceptsRangedID`, `TestSetupChecksPermissionsBeforeCreatingAnything`, `TestSetupRejectsEncryptedJoinPathsAndAcceptsOtherEncryptedFields` | R + M + N + A | pending final run |
| CFG-03 | `TestSetupRejectsCorruptStateBeforeAnyWrites` | R + M | pending final run |
| CFG-04 | `TestNormalizationEquivalenceAndIndependentCopies`, `TestAppendixCanonicalFixtures` | U | pending final run |
| CFG-05 | `TestLookupsPreserveOrderAndScopedNames` | U | pending final run |
| CFG-06 | `TestRejectInvalidConfigurations`, `TestStrictUnicodeAndCanonicalEscaping` | U | pending final run |
| CFG-07 | `TestLookupsPreserveOrderAndScopedNames`, `TestLookupUnionAndZeroMatches` | U + R + M | pending final run |
| IDX-01 | `TestSetupCreatesCompleteInitialStateAndRequiredIndexes`, `TestSetupAcceptsCompatibleExistingOptionsAndNonUniqueIndex` | R + M | pending final run |
| IDX-02 | `TestSetupRejectsIndexConflictsWithoutRepair` | R + M | pending final run |
| INIT-01 | `TestSetupConcurrentInitializersAdoptOnlyCompatibleState`, `TestSetupFailureRollsBackAllInitialRecords` | R + M | pending final run |
| INIT-02 | `TestSetupConcurrentInitializersAdoptOnlyCompatibleState` | R + M | pending final run |
| BSON-01 | `TestWriterPreservesBSONValuesAndCurrentIDRepresentation`, `TestWriterUsesNativeLookupSemanticsAndOriginalPaths` | R + M | pending final run |
| BSON-02 | `TestWriterPreservesBSONValuesAndCurrentIDRepresentation`, `TestWriterProjectsBaselineAndDeletesAbsentSource` | R + M | pending final run |
| BSON-03 | `TestWriterPreservesBSONValuesAndCurrentIDRepresentation` | R + M | pending final run |
| PROJ-01 | `TestWriterProjectsBaselineAndDeletesAbsentSource` | R + M | pending final run |
| PROJ-02 | `TestWriterUsesNativeLookupSemanticsAndOriginalPaths` | R + M | pending final run |
| PROJ-03 | `TestWriterUsesNativeLookupSemanticsAndOriginalPaths` | R + M | pending final run |
| PROJ-04 | `TestWriterUsesNativeLookupSemanticsAndOriginalPaths` | R + M | pending final run |
| PROJ-05 | `TestWriterUsesNativeLookupSemanticsAndOriginalPaths` | R + M | pending final run |
| PROJ-06 | `TestWriterPreservesBSONValuesAndCurrentIDRepresentation`, `TestWriterProjectsBaselineAndDeletesAbsentSource` | R + M | pending final run |
| FAN-01 | `TestLookupChangePropagatesAtCapacityOne`, `TestLookupUnionAndZeroMatches`, `TestLookupInterruptedEnumerationReplaysWithoutEarlyCheckpoint` | R + M | pending final run |
| FAN-02 | `TestLookupChangePropagatesAtCapacityOne`, `TestLookupInterruptedEnumerationReplaysWithoutEarlyCheckpoint` | R + M | pending final run |
| FAN-03 | `TestLookupUnionAndZeroMatches` | R + M | pending final run |
| FAN-04 | `TestLookupInterruptedEnumerationReplaysWithoutEarlyCheckpoint`, `TestLookupCrashAndConcurrentRelationChangesConverge` | R + M | pending final run |
| FAN-05 | `TestLookupCrashAndConcurrentRelationChangesConverge` | R + M | pending final run |
| BUF-01 | `TestSourceBufferKeepsLaterGenerationAndCountsBothSlots`, `TestSourceLaterUpdateSurvivesDetachedSnapshot` | U + R + M | pending final run |
| BUF-02 | `TestSourceBufferCapacityOneWakesOnCheckpointAndCancellation`, `TestSourceCapacityOneProcessesPrefetchedBatchAndTypedIDs`, `TestSourceCancellationWakesFullBufferAndKeepsClientUsable`, `TestSourceReleaseStopsIdleReader` | U + R + M | pending final run |
| SCHED-01 | `TestSourceSchedulingRespectsThrottleAndDebounceCeiling`, `TestSourceReopenPreservesCheckpointThrottle` | U + R + M | pending final run |
| CAUSAL-01 | `TestSourceDeliveredEventCausallyBoundsDelayedSnapshot`, `TestSourcePausedShardCannotCompleteCausalPrefix` | R + M (physical pause: M) | pending final run |
| CAUSAL-02 | `TestWriterTransfersCausalChainAcrossSessions` | R + M | pending final run |
| LEASE-01 | `TestWriterContendersAcquireOnlyOneTenure` | R + M | pending final run |
| LEASE-02 | `TestWriterExpiredLeaseCannotStartTransaction` | R + M | pending final run |
| LEASE-03 | `TestWriterDelayedGuardCannotWriteAfterTakeover`, `TestWriterGuardWriteConflictsWithAcquisition` | R + M | pending final run |
| LEASE-04 | `TestWriterRenewReleaseAndStaleTenure`, `TestWriterDelayedGuardCannotWriteAfterTakeover` | R + M | pending final run |
| TX-01 | `TestSourceCrashAfterBatchRetainsPrefixForReplay`, `TestSourceAppliesEventsAndResumesFromDurablePrefix` | R + M | pending final run |
| TX-02 | `TestWriterUncertainCommitRevokesTenure`, `TestSourceUncertainCheckpointCannotBeOvertaken` | R + M | pending final run |
| TX-03 | `TestSourceCheckpointConditionalRecovery`, `TestSourceCompatibilityFailureKeepsSpecificError` | R + M | pending final run |
| ERR-01 | `TestEngineRetriesClosedConnectionsBeyondRound`, `TestSourceRetriesInfrastructureBeyondOneRound` | R + M | pending final run |
| ERR-02 | `TestDeadLetterOversizedProjectionIsolatedFromHealthyBatch`, `TestDeadLetterStreamPrefixesAndCrossStreamResolution` | R + M | pending final run |
| ERR-03 | `TestDeadLetterPersistenceFailureKeepsPrefixUncommitted` | R + M | pending final run |
| ERR-04 | `TestDeadLetterReplayReopensStableEpisodeAndNumericSuccessResolvesAll`, `TestDeadLetterStreamPrefixesAndCrossStreamResolution` | R + M | pending final run |
| REF-01 | `TestRefreshFirstStartBuildsBaselineWithoutLeadershipPolicy` | R + M | pending final run |
| REF-02 | `TestRefreshInterruptedPhasesRestartWholeBaseline` | R + M | pending final run |
| REF-03 | `TestRefreshFullStagingAllowsScanAndFiniteCatchup` | R + M | pending final run |
| REF-04 | `TestRefreshIdleBoundaryResumesAcrossTakeover` | R + M | pending final run |
| REF-05 | `TestRefreshFullStagingAllowsScanAndFiniteCatchup` | R + M | pending final run |
| REF-06 | `TestRefreshHistoryLossRestartsAllStreamGenerations` | R + M | pending final run |
| REF-07 | `TestRefreshInterruptedPhasesRestartWholeBaseline` | R + M | pending final run |
| REF-08 | `TestRefreshScansAndReconcilesAcrossBSONTypes` | R + M | pending final run |
| DDL-01 | `TestDeadLetterDDLRequiresExplicitRepairAndFullBaseline`, `TestSourceEventPolicyDoesNotAcknowledgeUnsafeEvents` | R + M | pending final run |
| HEALTH-01 | `TestEngineIdleLeaderAndStandbyExpireFailedObservations` | R + M | pending final run |
| HEALTH-02 | `TestEngineStandbyReportsStallWithoutStealingHealthyLease` | R + M | pending final run |
| HEALTH-03 | `TestEngineIdleLeaderAndStandbyExpireFailedObservations` | R + M | pending final run |
| STOP-01 | `TestEngineRunsStopsAndRestartsBorrowedClient`, `TestEngineStopDrainsAcceptedEventsWithoutDebounce`, `TestEngineNormalStopFinishesAcceptedFanoutAndKeepsRenewal`, `TestEngineConcurrentRefreshStopAndRestartAfterDrainDeadline` | R + M | pending final run |
| STOP-02 | `TestEngineForcedStopDiscardsAcceptedWorkAndReplaysOnRestart`, `TestEngineConcurrentRefreshStopAndRestartAfterDrainDeadline` | R + M | pending final run |
| STOP-03 | `TestEngineReleaseFailureReportsCleanupFailureAndKeepsClient`, `TestEngineDrainFailureWinsOverReleaseFailure`, `TestEngineRenewalFailureCannotReportSuccessfulDrain` | R + M | pending final run |
| LIFE-01 | `TestEngineBeforeStartAndInvalidAdmission`, `TestEngineConcurrentStartsShareSuccessfulStartup`, `TestEngineFailedConcurrentStartupIsSharedAndStopWaits`, `TestEngineConcurrentRefreshStopAndRestartAfterDrainDeadline`, `TestEngineRefreshRechecksShutdownAfterWaitingForWriter` | R + M | pending final run |
| OBS-01 | `TestEngineRunsStopsAndRestartsBorrowedClient`, `TestEngineObserverSaturationCannotBlockCheckpoints` | R + M | pending final run |
| DEPLOY-01 | `TestEngineConvergesAcrossStepdownAndRollingPatch` | E | pending final run |
| DEPLOY-02 | `TestEngineShardedInputsConvergeAcrossLeadership`, `TestSourcePausedShardCannotCompleteCausalPrefix`, `TestWriterTransfersCausalChainAcrossSessions`, `TestWriterDelayedGuardCannotWriteAfterTakeover`, `TestSetupEnforcesShardKeysAndAcceptsRangedID` | M | pending final run |
