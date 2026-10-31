# 05: Propagare modifiche lookup con fan-out limitato

**Status:** claimed

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 04.

**What to build:** stream delle lookup e unione delle relazioni per alias ripetuti; enumerazione a blocchi e replay sicuro senza checkpoint anticipati.

**Acceptance criteria:**

- [ ] §9; FAN-01..05, incluse capacità 1, query interrotta e modifica concorrente della relazione.

## Comments

2026-10-31: user confirmed `Tenure.RunStreams(ctx)` as public test seam, with real MongoDB output/checkpoint assertions and fault/concurrency barriers. Baseline `245832e`. Docker socket access is denied in this session; integration acceptance remains pending.
