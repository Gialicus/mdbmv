# Conformance report

Specification revision: 2. Go: 1.27.3 darwin/arm64. MongoDB setup: server 8.0.32, Go driver v2.9.2; replica set and mongos.

Status `not run` is not acceptance evidence. Unit-test mappings are added only after verification.

| Scenario | Test / environment | Status |
| --- | --- | --- |
| CFG-01 | TestRejectInvalidConfigurations; TestSetupValidatesEveryConfigBeforeUsingDatabase | pure validation and setup rejection before database use passed; no worker lifecycle implemented |
| CFG-02 | TestSetupRejectsIncompatibleLastViewWithoutWrites; TestSetupRejectsUnsupportedCollectionProfiles; TestSetupRejectsUnsupportedServersBeforeWrites; TestSetupEnforcesShardKeysAndAcceptsRangedID; TestSetupChecksPermissionsBeforeCreatingAnything; TestSetupRejectsEncryptedJoinPathsAndAcceptsOtherEncryptedFields; MongoDB 8.0.32 replica set and mongos unless fixture-specific | setup integration passed; incompatible profiles/topologies/permissions cause no writes |
| CFG-03 | TestSetupRejectsCorruptStateBeforeAnyWrites; MongoDB 8.0.32 replica set and mongos unless fixture-specific | setup integration passed; fingerprint/schema/record/UUID failures cause no writes |
| CFG-04 | TestNormalizationEquivalenceAndIndependentCopies; TestAppendixCanonicalFixtures | unit passed |
| CFG-05 | TestLookupsPreserveOrderAndScopedNames | unit passed after review correction |
| CFG-06 | TestRejectInvalidConfigurations; TestStrictUnicodeAndCanonicalEscaping | unit passed |
| CFG-07 | TestLookupsPreserveOrderAndScopedNames | scoped config unit passed; union fan-out not implemented |
| IDX-01 | TestSetupCreatesCompleteInitialStateAndRequiredIndexes; TestSetupAcceptsCompatibleExistingOptionsAndNonUniqueIndex; MongoDB 8.0.32 replica set and mongos unless fixture-specific | setup integration passed; automatic _id indexes accepted, required secondary indexes created |
| IDX-02 | TestSetupRejectsIndexConflictsWithoutRepair; MongoDB 8.0.32 replica set and mongos unless fixture-specific | setup integration passed; conflicting name/keys/options/collation left unchanged |
| INIT-01 | TestSetupConcurrentInitializersAdoptOnlyCompatibleState; TestSetupFailureRollsBackAllInitialRecords; MongoDB 8.0.32 replica set and mongos unless fixture-specific | setup integration passed; 8 concurrent initializers, injected failure after inserts rolls back entire record set |
| INIT-02 | TestSetupConcurrentInitializersAdoptOnlyCompatibleState; MongoDB 8.0.32 replica set and mongos unless fixture-specific | setup integration passed; incompatible group rejected, winning state preserved |
| BSON-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| BSON-02 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| BSON-03 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| PROJ-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| PROJ-02 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| PROJ-03 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| PROJ-04 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| PROJ-05 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| PROJ-06 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| FAN-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| FAN-02 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| FAN-03 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| FAN-04 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| FAN-05 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| BUF-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| BUF-02 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| SCHED-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| CAUSAL-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| CAUSAL-02 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| LEASE-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| LEASE-02 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| LEASE-03 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| LEASE-04 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| TX-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| TX-02 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| TX-03 | Pending later-ticket implementation; environments available, scenario not executed | not run |
| ERR-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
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
| DDL-01 | Pending later-ticket implementation; environments available, scenario not executed | not run |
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
Causal transaction chaining, fencing, stream tokens, complete refresh, failover,
and rolling patches remain unimplemented and unverified. The manifest's 8.0
allowlist applies to `Setup` only. Integration commands and cleanup are in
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
