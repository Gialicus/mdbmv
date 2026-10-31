# 09: Dimostrare la conformità sui deployment supportati

**Status:** claimed

**Contract:** [spec.md](../../../spec.md), revision 2.

**Blocked by:** 08.

**What to build:** harness riproducibile di replica set e sharding, prove di stepdown/rolling patch e failure injection; documentazione pubblica e report scenario → test → ambiente/versione → risultato.

**Acceptance criteria:**

- [ ] DEPLOY-01..02 e ogni scenario §16.2 superato; mapping driver, manifest release, limiti di risorse, errori e operazioni di manutenzione documentati; revisione finale Standards + Spec completata.

## Comments

2026-10-31: selected after resolved ticket 08; implementation baseline `c655647`.
Building reproducible election/rolling-patch fixtures and deployment evidence.
Acceptance remains open until all required real-server scenarios pass.

Partial implementation: `aa3d5fe` adds the three-voter harness and deployment
documentation; `7a5254c` reconciles release scope and records independent review.
Public test boundaries proposed for the new cases: Engine Start/Stop/Health,
observable MongoDB results and external Docker fault controls. Awaiting the
explicit boundary confirmation required by the invoked TDD skill before adding
these new tests. This does not mark DEPLOY-01/02 as passed.

2026-10-31: user confirmed the proposed public Engine/real MongoDB/external
fault-control test boundaries. Deployment implementation and final review resume.

## Partial verification evidence

2026-10-31: clean three-voter start/stepdown/rolling-upgrade smoke passed for
MongoDB 8.0.16 → 8.0.32, with retained volumes and all three final versions
checked. Repeating the same patch is rejected before member replacement.
No Engine workload ran during these topology changes.

Existing full suite, cache disabled, all documented positive, negative,
authenticated and physical causal-shard-pause fixtures enabled:
`go test -count=1 -race -cover -json ./...` **passed**, **371.646s**, **88.5%
statement coverage**, **115 top-level tests / 490 passed cases**, no races.
Three replica-set branches intentionally skip sharding-only assertions, which
execute through mongos. MongoDB **8.0.32**, Go **1.27.3 darwin/arm64**, driver
**v2.9.2**. This revalidates the existing suite, not new deployment acceptance.

Independent review through `7a5254c`: Standards **0 findings**; Spec **0
identified implementation defects, 3 incomplete acceptance obligations**.
See [review](../../../docs/reviews/ticket09.md). Shell syntax, go vet, changed
local documentation links, release manifest JSON and diff checks pass.
