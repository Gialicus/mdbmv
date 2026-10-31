# 08: Gestire lifecycle, health e arresto concorrenti

**Status:** resolved

**Contract:** [spec.md](../../../spec.md), revision 2.

**Blocked by:** 07.

**What to build:** API start/stop/refresh/health completa, osservazioni cached e freschezza conservativa, shutdown con drain o forzato e nessun task orfano; client preso in prestito resta utilizzabile.

**Acceptance criteria:**

- [x] §3, §13..14; LIFE-01, STOP-01..03, HEALTH-01..03, OBS-01; timeout finiti e ordine degli errori di ammissione.


## Comments

2026-10-31: user confirmed public TDD boundaries Engine.Start/Stop/
RefreshFullView/Health and observer, real MongoDB assertions and concurrency/fault
barriers. Implementation baseline `63ad390` on `implement/mdbmv-go`.
Implementation, acceptance evidence and independent review are in progress.


## Completion evidence

2026-10-31: `35335df` implements Engine lifecycle, renewal/acquisition,
refresh arbitration, cached health, observer delivery and bounded shutdown.
Corrections `624698d`, `5ee14ad`, `44bf01a` and `3cb45e8` close independent
review findings; `f979810` makes the public writer-wait fixture independent of
mongos setup retries.

Full corrected suite on `f979810`, with all documented positive, negative,
authenticated and physical causal-shard-pause fixtures enabled:
`go test -race -cover -json ./...` **passed**, **372.942s**, **88.4% statement
coverage**, **115 top-level tests / 490 passed cases**, no races. Three
replica-set branches of sharding-only scenarios intentionally skip and execute
through mongos. Actual server versions: **MongoDB 8.0.32** replica set and
mongos; **Go 1.27.3 darwin/arm64**, driver **v2.9.2**.

LIFE-01, STOP-01..03, HEALTH-01..03 and OBS-01 are mapped in
[conformance](../../../docs/conformance.md). Coverage includes shared startup
success/failure, stop waiting startup, queued and canceled refresh callers,
shutdown admission priority after writer-lock waits, per-request leadership
revalidation, idle/full accepted staging/fan-out/refresh shutdown, continued
renewal during drain, forced-stop replay and new instance IDs, drain deadlines,
release failures and error precedence, stale observations, idle readiness,
stalled external-holder observation without takeover, immediately sticky local
safety, independent nonblocking snapshots, observer panic and saturated queues.
The stalled-holder fixture is an externally maintained lease with runnable
flags and server-time progress; it does not claim an OS process freeze test.

Independent Standards and Spec reviews have **0 outstanding findings each**
through `f979810`. `go vet`, gofmt, shell syntax, changed Markdown local links
and diff checks pass. Public API and ownership/timeout/resource/metric semantics
are documented in [lifecycle](../../../docs/lifecycle.md); findings and fixes
are recorded in [review](../../../docs/reviews/ticket08.md).

Early non-passing attempts (a mongos fixture-drop timeout and a writer-wait
barrier triggered prematurely by setup retries) are not acceptance evidence.
The final isolated suite above passes on the final implementation. Ticket 09 is
now eligible; elections, rolling patch upgrades and final deployment-wide
conformance remain its scope.

Dedicated fixture containers and network were removed after verification;
Docker inspection confirms no `mdbmv-ticket02-*` containers remain.
