# 09: Dimostrare la conformità sui deployment supportati

**Status:** resolved

**Contract:** [spec.md](../../../spec.md), revision 2.

**Blocked by:** 08.

**What to build:** harness riproducibile di replica set e sharding, prove di stepdown/rolling patch e failure injection; documentazione pubblica e report scenario → test → ambiente/versione → risultato.

**Acceptance criteria:**

- [x] DEPLOY-01..02 e ogni scenario §16.2 superato; mapping driver, manifest release, limiti di risorse, errori e operazioni di manutenzione documentati; revisione finale Standards + Spec completata.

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


## Completion evidence

2026-10-31: `cf5bd23` adds public Engine proof for primary stepdown/rolling
patches, closed-connection retry and physically separated sharded inputs with
leadership transfer. `e0144c4` strengthens ERR-01 with an observed Engine
retry-round exhaustion and corrects environment disclosure. The user confirmed
all new test boundaries before these tests were written.

Complete uncached race-enabled suite on **`e0144c4`**, every documented
environment enabled: `go test -count=1 -race -cover -timeout=20m -json ./...`
**passed**, **485.249s**, **88.6% statement coverage**, **118 top-level tests /
498 passed cases**, no races. Exactly four replica-set branches of sharding-only
tests intentionally skip; their mongos branches pass. All **60 required §16.2
scenario IDs** map to passing tests; all **78 distinct mapped test names** were
checked against the final Go JSON report.

Go **1.27.3 darwin/arm64**, MongoDB driver **v2.9.2**. Ordinary replica set and
mongos: **8.0.32**. Three-voter rolling fixture: **8.0.16 → 8.0.32** with actual
primary changes and **37/1,356** concurrent source/lookup write pairs during
stepdown/upgrade. The full ordinary suite is not claimed on patch 8.0.16.
Negative **7.0.43** is rejected. No other family or whole-sharded-cluster rolling
upgrade is claimed; the runtime family allowlist remains unchanged at `8.0`.

Final scenario/version/result report and release metadata: **`e3e27c6`**.
Independent Standards and Spec reviewers rechecked both code and final evidence:
**0 outstanding findings on each axis**, independently verifying the JSON
counts, all scenario IDs and the version/topology limitations. See
[current matrix](../../../docs/conformance-matrix.md),
[conformance report](../../../docs/conformance.md),
[review](../../../docs/reviews/ticket09.md), and
[deployment reproduction](../../../docs/deployment-testing.md).

Public driver mapping, release manifest, resource bounds, eventual/incremental
visibility, dead-letter exceptions, exclusive output ownership, error mapping
and offline recovery procedures are documented. No runtime API or production
behavior change was needed. The initial unconditional Stop-success expectation
was corrected to accept only the infrastructure cleanup diagnostics permitted
by §13 while still verifying stopped tasks/cursors and a usable borrowed client.
It cannot mask drain failure or unrelated cleanup causes.

`go vet`, gofmt, shell syntax, Markdown local links, scenario/test declarations,
manifest JSON and diff checks pass. Dedicated fixture containers, rolling data
volumes and network have been removed; Docker inspection confirms no mdbmv
fixture resources remain. All nine implementation tickets are now resolved.
