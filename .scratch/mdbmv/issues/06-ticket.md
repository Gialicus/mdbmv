# 06: Costruire e recuperare una baseline completa

**Status:** resolved

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 05.

**What to build:** primo avvio, refresh esplicito, takeover e perdita di history eseguono il protocollo completo di scan, riconciliazione e catch-up.

**Acceptance criteria:**

- [x] §11; REF-01..08, anche stream inattivi, staging pieno e crash a ogni transizione durevole. Il refresh resta visibile in modo non atomico.

## Comments

2026-10-31: user confirmed public TDD seams `Tenure.Run(ctx)` and
`Tenure.Refresh(ctx)`, with real MongoDB output, durable-state and interruption
assertions. Baseline `033a064`. Implementation and acceptance verification in progress.


## Completion evidence

2026-10-31: `46e4f92` implements the confirmed `Tenure.Run(ctx)` /
`Tenure.Refresh(ctx)` boundaries. `49ca9ed`, `9530d22` and `3d02f20` correct
terminal-error precedence across refresh admission, concurrent failures,
cancellation and counter-retry admission. The driver causal timestamp is copied
per session to avoid a pointer race during concurrent enumeration.

REF-01..08 execute on MongoDB **8.0.32** replica set and mongos, Go **1.27.3**,
driver **v2.9.2**. Tests cover initial population despite takeover policy false;
interruption after every durable phase and between batch commits; mixed BSON
IDs including null; idle timestamp restart; bounded staging and finite catch-up
under continuous traffic; the same cursors after completion; source/lookup
history loss and all-stream generation reset. Additional tests cover serialized
explicit refreshes, retry exhaustion/automatic recovery, catch-up failures,
phase exclusion, renewal/readiness, lease loss, overflow and observed DDL.

Full suite on `9530d22` with all documented fixture variables and physical shard
pause enabled: **passed**, **240.567s**, **87.2% statement coverage**. Three
sharding-only replica-set branches skip intentionally and execute via mongos.
The final isolated fallback correction `3d02f20` passes affected real-MongoDB
race-enabled safety/counter tests: **10.370s**, no skips. `go vet`, gofmt, shell
syntax and diff checks pass. Independent Standards + Spec reviews of the final
code: **0 outstanding findings on either axis**.

See `docs/refresh.md`, `docs/conformance.md`, `docs/reviews/ticket06.md`.
Crash tests cancel/join volatile workers and acquire a new tenure; they do not
kill an OS process. Document isolation/dead letters, lifecycle/health and
failover/rolling upgrades remain tickets 07–09. Ticket 07 is now eligible.
