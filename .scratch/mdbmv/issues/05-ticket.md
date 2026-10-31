# 05: Propagare modifiche lookup con fan-out limitato

**Status:** claimed

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 04.

**What to build:** stream delle lookup e unione delle relazioni per alias ripetuti; enumerazione a blocchi e replay sicuro senza checkpoint anticipati.

**Acceptance criteria:**

- [ ] §9; FAN-01..05, incluse capacità 1, query interrotta e modifica concorrente della relazione.

## Comments

2026-10-31: user confirmed `Tenure.RunStreams(ctx)` as public test seam, with real MongoDB output/checkpoint assertions and fault/concurrency barriers. Baseline `245832e`. Docker socket access is denied in this session; integration acceptance remains pending.

## Work in progress evidence

Draft commit `9064358` adds `RunStreams`, per-collection guarded checkpoints,
causal bounded lookup enumeration and the first capacity-one integration test.
The first red build proved `RunStreams` absent; after implementation the suite
compiles and non-integration tests pass. MongoDB tests skip without fixture env.
An explicit integration attempt on 2026-10-31 failed during fixture Ping:
`dial tcp 127.0.0.1:27180: connect: operation not permitted`. Docker socket access
also returns permission denied. Neither result is acceptance evidence.

Independent Standards and Spec review identified shared startup acknowledgments,
duplicated opening logic, source-specific shared names, missing public resource
bounds, and incomplete acceptance tests. Code/documentation corrections address
the first four; acceptance coverage and execution remain pending. See
`docs/reviews/ticket05.md`. No FAN conformance is claimed; do not start ticket 06.
