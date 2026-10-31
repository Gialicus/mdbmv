# Ticket 09 review

Baseline: `c655647`. Harness: `aa3d5fe`. Deployment tests: `cf5bd23`.
Review corrections: `e0144c4`. Independent Standards and Spec reviewers examined
`git diff c655647...HEAD` and rechecked corrections through `e0144c4`.
The user confirmed public Engine/Setup APIs, real MongoDB output assertions,
observer delivery and external fault controls before new tests were written.

## Standards

**0 documented-standard violations; 0 outstanding material heuristic findings.**

Dedicated fixture names, retained volumes, digest-pinned images, forward-patch
validation and dynamic role checks keep infrastructure operations isolated.
Maintenance subprocesses and database operations are bounded, subprocesses are
joined, and stopped lifecycle/client ownership is asserted. The longer test
functions remain coherent scenario narratives; fixture expressions do not need
additional abstractions. No production API changes were introduced.

## Spec

**0 outstanding findings through `e0144c4`.**

The initial network test counted failed aggregates, which could include health
observations and driver-managed stream retries. It now additionally requires an
observed public `retry_exhausted` / `retry_round_total` event after startup before
accepting convergence. A quiet observation interval lets injected failures reach
processing. Both replica set and mongos pass the strengthened check.

The matrix now correctly includes R+M for the integration portion of SCHED-01
and four intentional replica-set skips for sharding-only scenarios. All 60
specification §16.2 rows map to existing tests and explicit environments.
Current driver/setup/support documentation is reconciled with implemented scope.

DEPLOY-01 exercises actual stepdown and rolling patch replacement during
concurrent source/lookup writes, exact final convergence, non-regressing sampled
output and absence of dead letters. DEPLOY-02 adds Engine orchestration on
physically separated ranged `_id` sharded inputs, causal event bounds,
transactional lookup and majority commits, numeric-equivalent uniqueness,
standby rejection and increasing fences on takeover. Suspended-shard and stale
writer tests independently prove the database causal/fencing protocols.

## Validation and interpretation

A clean targeted DEPLOY-01 run on MongoDB 8.0.16 → 8.0.32 passed in **80.05s**
(**81.717s** package elapsed with the race detector). The sharded Engine test
passed through mongos; its replica-set branch intentionally skips. The strengthened
network-round test passed on both topologies in **22.42s** (**24.091s** package).

An initial deployment test incorrectly required unconditional nil from Stop.
A short stepdown reproduction showed `ShutdownCleanupFailed` with an
infrastructure cause after successful convergence. Specification §13 explicitly
preserves resource-cleanup errors. The corrected test permits only that code
with infrastructure-only causes, verifies stopped health and zero local streams,
checks a second Stop is a no-op, and pings the borrowed client. It rejects drain
failure and unrelated cleanup causes. No production behavior was changed to
hide diagnostics. The three-run stepdown diagnostic probe also demonstrated
safe reacquisition after an uncertain commit, including lease-expiry waiting;
no unconditional convergence-within-TTL promise is made.

The final complete suite on `e0144c4`, with every documented environment flag
enabled, cache disabled and the race detector, **passes**: **485.249s**, **88.6%
coverage**, **118 top-level tests / 498 passed cases**, no races. Four replica-set
branches of sharding-only scenarios intentionally skip and execute through
mongos. All 60 required scenarios and every named mapping test are verified
against the final JSON output; see [conformance](../conformance.md). Static checks
(go vet, gofmt, shell syntax, scenario/test declaration mapping, Markdown local
file links, JSON and diff checks) pass. Debug instrumentation was removed.

Standards: **0 outstanding**. Spec: **0 outstanding**. Full-suite acceptance and
release evidence are recorded in the current conformance report and manifest.


Both reviewers additionally rechecked the final evidence/manifest commit
`e3e27c6`, independently verifying the JSON counts, every mapped test, all 60
scenario IDs and disclosed version/topology limits. Final result remains
**Standards 0 outstanding; Spec 0 outstanding**. Dedicated fixture cleanup
completed and Docker inspection confirms no mdbmv fixture resources remain.
