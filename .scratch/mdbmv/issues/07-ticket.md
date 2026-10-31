# 07: Isolare documenti falliti e rendere durevole lo stato broken

**Status:** resolved

**Contract:** [spec.md](../../../spec.md), revision 2.

**Blocked by:** 06.

**What to build:** errori infrastrutturali ritentati; errori documentali isolati e dead-lettered prima del checkpoint; successo risolve gli episodi tra stream; DDL pericoloso ferma la view.

**Acceptance criteria:**

- [x] §12 e appendice B; ERR-01..04, DDL-01; tentativi non gonfiati dal replay e procedura di riparazione esplicita.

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


## Completion evidence

2026-10-31: `7fcf77a` implements document isolation and offline repair;
`8a2b377` corrects conservative attribution and bounds isolated retry state;
`803fedb` corrects the test projection monitor; `0fe1bf3` reconciles failed IDs
absent from both source and output during refresh.

The user-confirmed `Apply`, `RunStreams`, `Run` / `Refresh` boundaries verify
ERR-01..04 and DDL-01 on MongoDB **8.0.32** replica set and mongos. Coverage
includes healthy peers beside an oversized projection, previous-output retention,
dead letters before prefix checkpoints, persistence failures/retry ownership,
raw BSON episode identity (Appendix B), replay/reopening, numeric-equivalent and
cross-stream success/deletion resolution, refresh with dead letters, orphaned
failed IDs, internal corruption, source/lookup drop and rename, explicit UUID
repair and a fresh complete baseline.

Full corrected suite on `0fe1bf3`, all documented positive/negative/authenticated
fixtures and physical causal-shard pause enabled: **passed**, **306.578s**,
**87.9% statement coverage**, **98 top-level tests / 441 passed cases**, no
races. Three replica-set branches of sharding-only scenarios intentionally skip
and execute through mongos. Go **1.27.3**, driver **v2.9.2**. `go vet`, gofmt,
shell syntax, Markdown local-link and diff checks pass. Independent Standards
and Spec reviews through the final correction: **0 outstanding findings each**.

The fixed projection language has no safely established UnknownDocument
server-code mapping: unknown errors remain infrastructure and cannot authorize
a checkpoint or arbitrary dead letter. Synthetic poisonRetries conformance is
not claimed. Supported classification and exact offline maintenance operations
are documented in `docs/errors.md`; scenario evidence and reviews are in
`docs/conformance.md` and `docs/reviews/ticket07.md`.

Dedicated test fixtures are removed after verification. Ticket 08 is eligible;
full engine lifecycle/health/observer and deployment failover/rolling-upgrade
conformance remain tickets 08–09.
