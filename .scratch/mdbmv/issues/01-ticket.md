# 01: Validare una configurazione prima di accedere al database

**Status:** resolved

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** nessuno.

**What to build:** API Go di validazione e normalizzazione, errori stabili e fingerprint canonico; configurazioni invalide non effettuano operazioni DB.

**Acceptance criteria:**

- [x] §4 e appendice A; CFG-01, CFG-04..07; copia degli input, opzioni e Unicode rigorosi.

## Evidence

Implemented `ParseConfigs`, `NormalizeConfigs`, canonical bytes/fingerprints and stable `InvalidConfig` errors. Tests include all Appendix A digests, strict Unicode, unknown properties, option ranges, normalization/copying, scoped aliases, lookup ordering, mapped fields and localField changes, 256/257 fields and 32/33 lookups.

`GOCACHE=/tmp/mdbmv-build go test -race -cover ./...`: pass, 93.0% statements. `go vet ./...`: pass. gofmt: clean. Standards and Spec reviews completed on new files (Git diff unavailable); all three findings corrected. Git commit unavailable because `.git` writes are denied. Database startup remains ticket02; no MongoDB integration acceptance claimed.
