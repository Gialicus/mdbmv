# Implementation status

Contract: [specification revision 2](../spec.md).

Configuration validation and canonical fingerprints (ticket 01) are implemented.
Ticket 02 is resolved and adds the public `Setup(ctx, database, configs)` API for deployment and
namespace preflight, required indexes, durable compatibility checks, and atomic
initialization. It does not start workers or materialize documents. Ticket 03 is
resolved with fenced leases and current-state materialization. Ticket 04 is
resolved with source processing and prefix checkpoints; see [source scope](source.md). Ticket 05 is resolved with lookup streams, bounded union fan-out and replay
from per-collection checkpoints. Ticket 06 is resolved with full baseline scan,
reconciliation, finite catch-up and whole-view history recovery through
`Run` / `Refresh`; see [refresh scope](refresh.md). Ticket 07 is resolved with singleton isolation, durable dead letters and explicit
offline repair; see [failure handling](errors.md). Ticket 08 is resolved with lifecycle, cached health and observer delivery.
Ticket 09 is resolved: all 60 specification revision 2 scenarios pass on the
declared MongoDB 8.0 family. The current mapping, versions and limits are in
[conformance](conformance.md) and the [scenario matrix](conformance-matrix.md).

## Verified environment

- Go `go1.27.3 darwin/arm64`, driver `go.mongodb.org/mongo-driver/v2 v2.9.2`.
- MongoDB **8.0.32**: single-node replica set, authenticated replica set,
  and a cluster through mongos (two shards since ticket 04).
- Negative fixtures: standalone, MongoDB 7 replica set, direct shard connection.
- Three-voter rolling maintenance **8.0.16 → 8.0.32**, recorded in
  [conformance](conformance.md).
- Reproducible lifecycle: `bash scripts/mongodb-test-env.sh start|stop`.
- Git branch `implement/mdbmv-go`; baseline before ticket 02 implementation is
  `5d482f4`. Earlier sandbox restrictions were overcome with escalation.

See [setup contract](setup.md), [test environment](test-environment.md), and
[scenario evidence](conformance.md) for verification commands and scope.

## Ticket 02 verification

Full suite including replica-set, mongos, authenticated and negative fixtures:
`go test -race -cover ./...` passed, **85.5% statement coverage**. `go vet`,
gofmt, shell syntax and diff checks passed. Independent Standards and Spec
reviews have zero unresolved findings. See [review](reviews/ticket02.md).

## Ticket 04 verification

Full suite on the corrected implementation, including physical shard pause and
all positive/negative/authenticated fixtures: `go test -race` with coverage
profiling passed in 122.339s, **86.2% statement coverage**. `go vet`, gofmt,
shell syntax and diff checks passed. Independent Standards and Spec reviews have
zero outstanding findings. See [review](reviews/ticket04.md),
[source contract](source.md) and [scenario evidence](conformance.md).

## Ticket 05 verification

Full suite including physical shard pause, positive/negative/authenticated
fixtures: race-enabled tests **passed**, **151.961s**, **86.3% coverage**.
MongoDB 8.0.32 on replica set and mongos; Go 1.27.3, driver v2.9.2.
FAN-01..05 and lookup DDL pass at the confirmed `RunStreams` boundary. Static
checks pass; independent Standards + Spec review has zero outstanding findings.
See [review](reviews/ticket05.md) and [stream contract](source.md).


## Ticket 06 verification

Complete race-enabled suite on `9530d22`, all documented MongoDB fixtures and
physical causal-shard pause enabled: **passed**, **240.567s**, **87.2% coverage**.
The final counter-cancellation fallback in `3d02f20` passes the affected real
MongoDB safety/counter tests with the race detector (**10.370s**, no skips).
Static checks pass. Independent Standards and Spec review through `3d02f20`:
**0 outstanding findings on each axis**. REF-01..08, explicit refresh retries,
default/optional takeover, lease loss, readiness during refresh and DDL during
scan are mapped in [conformance](conformance.md). See [review](reviews/ticket06.md)
for corrected safety races and evidence limits.


## Ticket 07 verification

Full corrected suite on `0fe1bf3`, including all documented MongoDB fixtures
and physical causal-shard pause: **passed**, **306.578s**, **87.9% coverage**,
**98 top-level tests / 441 passed cases**, no races. The three sharding-only
replica-set branches skip intentionally and execute through mongos. Static and
local documentation-link checks pass. Independent Standards and Spec review:
**0 outstanding findings on each axis**. ERR-01..04, DDL-01 and Appendix B are
mapped in [conformance](conformance.md); see [review](reviews/ticket07.md).

Unknown server failures remain infrastructure; no unsafe UnknownDocument
attribution or synthetic poisonRetries coverage is claimed. Offline repair
requires an explicit expected fence, validates complete compatibility, resets
all streams atomically and preserves locally sticky failures. A new Writer/Run
must complete a new baseline. Lifecycle/health/observer are implemented by ticket 08; see [engine contract](lifecycle.md).


## Ticket 08 verification

Full corrected suite on `f979810`, all documented MongoDB fixtures and physical
causal-shard pause enabled: **passed**, **372.942s**, **88.4% statement coverage**,
**115 top-level tests / 490 passed cases**, no races. Three sharding-only
replica-set branches intentionally skip and execute through mongos. Actual
MongoDB versions are **8.0.32** on both topologies; Go **1.27.3 darwin/arm64**,
driver **v2.9.2**. Static checks and changed local documentation links pass.
Independent Standards and Spec reviews have **0 outstanding findings each**.

The zero-value Engine now owns startup, acquisition/renewal, per-view Run,
refresh admission/serialization, conservative cached health and bounded
normal/forced shutdown. Stop joins every owned task, shares its result, preserves
durable replay after abandoned work and leaves the borrowed client usable.
Observer delivery is bounded and best effort. Local safety dominates remote
health; stale authority cannot stay ready. See [API](lifecycle.md),
[scenario evidence](conformance.md#ticket-08-lifecycle-scenarios) and
[review](reviews/ticket08.md). At this ticket's close, deployment elections,
rolling patch upgrades and final whole-engine release conformance were still
ticket 09. The next section records their result.

Dedicated fixture containers/network are removed after final verification.


## Ticket 09 verification

On `e0144c4`, the final complete suite with every documented environment flag,
including Engine rolling maintenance and physical shard suspension, passes:
**485.249s**, **88.6% statement coverage**, **118 top-level tests / 498 passed
cases**, no races. Four intentional replica-set sharding branches execute
through mongos. All 60 specification revision 2 scenarios are mapped in the
[current matrix](conformance-matrix.md), with exact environment/version and
result disclosure in [conformance](conformance.md). Driver **v2.9.2**, Go
**1.27.3 darwin/arm64**, MongoDB **8.0.32** on ordinary replica set/mongos;
three-voter rolling maintenance **8.0.16 → 8.0.32**. Negative version **7.0.43**
is rejected. Standards and Spec reviews have **0 outstanding findings each**.

The final ticket adds public Engine proof for actual stepdown/rolling patches,
real closed-connection retry rounds, and sharded input processing/leadership
transfer. The release manifest records the tested profiles. See
[deployment reproduction](deployment-testing.md) and [review](reviews/ticket09.md).
No new runtime API or production behavior was needed. An initial unconditional
Stop-success test expectation was corrected to preserve the specified
infrastructure cleanup diagnostic while still verifying stopped tasks/cursors
and a usable borrowed client. No full-sharded-cluster rolling upgrade, other
server family, OS process-kill proof or unconditional TTL convergence guarantee
is claimed. Dedicated fixture resources are removed after verification.
