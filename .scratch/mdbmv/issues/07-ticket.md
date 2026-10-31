# 07: Isolare documenti falliti e rendere durevole lo stato broken

**Status:** claimed

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 06.

**What to build:** errori infrastrutturali ritentati; errori documentali isolati e dead-lettered prima del checkpoint; successo risolve gli episodi tra stream; DDL pericoloso ferma la view.

**Acceptance criteria:**

- [ ] §12 e appendice B; ERR-01..04, DDL-01; tentativi non gonfiati dal replay e procedura di riparazione esplicita.

## Comments

2026-10-31: implementation started from `1366429` on `implement/mdbmv-go`.
User-confirmed TDD seams: `Tenure.Apply`, `Tenure.RunStreams`, `Tenure.Run` /
`Tenure.Refresh`, real MongoDB output/durable-state assertions, and Appendix B
BSON episode fixtures. Confirmation received before writing tests.
Dedicated integration fixtures are running.
Existing `TestSourceRetriesInfrastructureBeyondOneRound` and
`TestWriterReducesBatchWhenServerLimitRejectsTransaction` pass with `-race`
on replica set and mongos (5.644s). Implementation and acceptance verification
are in progress.
