# Conformance report

Specification revision: 2. Go: 1.27.3 darwin/arm64. MongoDB server/driver: not installed or tested.

Status `not run` is not acceptance evidence. Unit-test mappings are added only after verification.

| Scenario | Test / environment | Status |
| --- | --- | --- |
| CFG-01 | TestRejectInvalidConfigurations; NormalizeConfigs pure boundary | unit validation passed; start/no-task integration not implemented |
| CFG-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| CFG-03 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| CFG-04 | TestNormalizationEquivalenceAndIndependentCopies; TestAppendixCanonicalFixtures | unit passed |
| CFG-05 | TestLookupsPreserveOrderAndScopedNames | unit passed after review correction |
| CFG-06 | TestRejectInvalidConfigurations; TestStrictUnicodeAndCanonicalEscaping | unit passed |
| CFG-07 | TestLookupsPreserveOrderAndScopedNames | scoped config unit passed; union fan-out not implemented |
| IDX-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| IDX-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| INIT-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| INIT-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| BSON-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| BSON-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| BSON-03 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| PROJ-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| PROJ-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| PROJ-03 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| PROJ-04 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| PROJ-05 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| PROJ-06 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| FAN-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| FAN-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| FAN-03 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| FAN-04 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| FAN-05 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| BUF-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| BUF-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| SCHED-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| CAUSAL-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| CAUSAL-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| LEASE-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| LEASE-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| LEASE-03 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| LEASE-04 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| TX-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| TX-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| TX-03 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| ERR-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| ERR-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| ERR-03 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| ERR-04 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| REF-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| REF-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| REF-03 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| REF-04 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| REF-05 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| REF-06 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| REF-07 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| REF-08 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| DDL-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| HEALTH-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| HEALTH-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| HEALTH-03 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| STOP-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| STOP-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| STOP-03 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| LIFE-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| OBS-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| DEPLOY-01 | Pending implementation; MongoDB integration environments unavailable where required | not run |
| DEPLOY-02 | Pending implementation; MongoDB integration environments unavailable where required | not run |

## Unit verification

`GOCACHE=/tmp/mdbmv-build go test -race -cover ./...`: passed, 93.0% statements. `GOCACHE=/tmp/mdbmv-build go vet ./...`: passed. gofmt clean. Configuration golden fixtures are independent normative literals from Appendix A. Reviewed localField and mapped-field assertions independently change one input at a time.
