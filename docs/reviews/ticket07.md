# Ticket 07 review

Baseline: `1366429`. Implementation: `7fcf77a`; reviewed safety and ownership
corrections: `8a2b377`. `803fedb` narrows a test command monitor to source
projections, excluding the assertion's own dead-letter CountDocuments calls.
`0fe1bf3` adds refresh reconciliation for failed identities absent from both
source and output. Independent Standards and Spec agents reviewed the complete
baseline diff and rechecked the corrections. TDD boundaries were confirmed by the user before
writing tests: `Apply`, `RunStreams`, `Run` / `Refresh`, real MongoDB durable
state/output assertions, and Appendix B BSON fixtures.

## Standards

**0 documented-standard violations; 0 outstanding material judgment findings.**
The initial duplicated error-precedence guard is consolidated in
`retryPrecedence`. The durable stream reader belongs to Writer; maintenance no
longer constructs a non-authoritative Tenure solely to invoke it. Bounded
`documentWork` owns its batch, origin, phase check and pending isolation decision.

## Spec

**0 outstanding material findings.** The initial server-code whitelist could
attribute an unsupported operator error to an arbitrary document. It was
removed: code 17124 is unsupported for the generated pipeline, and unfamiliar
codes remain infrastructure. Appendix B tests exact BSON episode identity
independently of error classification. No safely established UnknownDocument
mapping or synthetic poisonRetries conformance is claimed.

Removing the tenure-wide poison map eliminates its capped-attempt,
numeric-equivalent counter-reset and abandoned-identity memory defects. A known
permanent oversized projection is isolated, then handled by a separate guarded
majority transaction with attempts=max(previous,1). Failed incremental
persistence retains that bounded work item's decision; waits release the writer
coordinator. Fan-out finishes an isolated persistence retry before abandoning
its cursor, then restarts whole-event enumeration after infrastructure failure.
Finite refresh catch-up keeps the refresh attempt budget.

A real MongoDB regression exposed an old dead letter surviving refresh after
its source was deleted before the new boundary and no output ever existed.
Refresh now also scans unresolved dead-letter source IDs with a bounded
ascending cursor in the reconciliation phase. The regression and the existing
refresh-dead-letter test pass on both deployments with the race detector.

Successful materialization/deletion resolves all database-equivalent episodes
across streams. Replay does not duplicate records or inflate attempts, and can
reopen a previously resolved episode. Internal malformed/oversized requests,
corruption and dangerous DDL fail closed rather than becoming document failures.

Offline repair validates deployment, namespaces, indexes and complete durable
state, requires the operator's observed broken fence and an expired lease,
increases fencing counters and resets every stream atomically. Input UUID
replacement requires explicit RebindInputs. Existing locally broken Writers
remain unusable; a fresh Writer/Run must complete a new baseline.

## Evidence limits

The complete final-suite evidence is recorded in [conformance](../conformance.md).
Fixtures run real MongoDB replica-set/mongos transactions and failCommand faults.
The fixed projection language safely attributes final BSON size overflow; other
unknown data failures remain unresolved and retried until diagnosed. Full engine
lifecycle/health/observer contracts remain ticket 08; elections and rolling
upgrades remain ticket 09.
