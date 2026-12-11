# Fenced batch writer

Ticket 03 exposes a manually driven database boundary for lease operations and
current-state materialization. Run `Setup` for the entire configuration set
first, then create one `Writer` per view per lifecycle with
`NewWriter(database, config)`. Both functions copy and normalize configuration.
The supplied MongoDB client remains borrowed. No streams, background renewal,
refresh scans, listeners, or lifecycle tasks are launched by this boundary.

```go
writer, err := mdbmv.NewWriter(database, config)
if err != nil { return err }
tenure, err := writer.Acquire(ctx, lifecycleInstanceID)
if err != nil { return err }
err = tenure.Apply(ctx, ids, eventClusterTime) // ids: []bson.RawValue
```

`Acquire` repeats read-only deployment/profile/index/state/UUID compatibility
checks. It never creates or repairs structures. A detected compatibility safety failure
sticks locally and revokes existing tenure authority. An authorized current
holder also attempts guarded broken-state persistence and conditional release;
failure to persist cannot restore local authority. A contender never modifies
another holder. Acquisition is one conditional
majority write using server time; an unexpired lease returns `NotLeader`.
`Tenure.Fence()` is an immutable BSON Int64 tenure number. Instance IDs are
caller-supplied globally unique lifecycle identifiers, never interpreted as
aggregation expressions. Reacquisition, including by the same instance, creates
a new tenure and increases the fence.

Call `tenure.Renew(ctx, LeaseSummary{...})` before expiry, at the configured
renewal interval. `Ready`, `WorkPending`, and `ProgressExpected` are cached caller
observations; the writer cannot establish baseline readiness. Renewal writes
server heartbeat/expiry timestamps without manufacturing progress. A zero match
or unconfirmed renewal revokes that tenure locally. `Release(ctx)` conditionally
releases this holder/fence and preserves refresh/resume state. A failed or lost
release cannot overwrite another tenure; natural expiry remains safe.

`Apply(ctx, ids, requiredClusterTime)` accepts at most
`min(maxBufferSize, flushTransactionBatchSize)` IDs. Explicit BSON null is a valid
ID; a missing/invalid raw value is rejected. The type byte plus exact BSON body
form deduplication keys; MongoDB equality determines existence and joins.
ObjectIds and their strings differ, while numeric representations can identify
the same source. Embedded BSON field order and selected value types survive.
Do not mutate input buffers concurrently with a call.

The writer serializes its lease and batch operations. Each batch starts with a
conditional lease write in a snapshot/majority transaction. Projection, source
existence, output delete/insert, resolution of all equivalent unresolved dead
letters, and progress timestamp commit together. Delete/insert supports a source
recreated with a different numeric `_id` representation. Output is exclusively
engine-owned. A transaction admitted before expiry may finish after expiry;
lease write conflicts prevent it from committing after a newer acquisition.
Fences and guard sequences never overflow: exhaustion fails closed with durable
broken reason `CounterExhausted` when authority permits that write.

Native aggregation traversal and equality joins select the minimum matching
non-null foreign `_id`. Each lookup reads the original source in the same
snapshot, independently of earlier aliases. Source and foreign documents are
projected before intermediate amplification; separate per-lookup queries avoid
retaining multiple complete foreign documents. Only missing fields become null;
existing undefined and all other BSON values are preserved. Root field order is
not contractual.

The per-view causal maximum includes acquisition, supplied event times, and
completed transaction operation times. Each new causally consistent session is
advanced before its first transactional guard. Monitored commands verify
snapshot `readConcern.afterClusterTime` on that first write. Sessions are never
used concurrently. Every transaction attempt and lease operation has a finite
`operationTimeoutMs`; transaction retries and commit retries are bounded by
`flushAttemptLimit` with interruptible jittered backoff. Transient transaction
errors retry the complete batch. Known size errors reduce batches recursively;
a safely attributed oversized singleton is durably dead-lettered in a separate
guarded transaction. Other singleton failures stay unresolved. Split batches are
visible incrementally and remain safe to replay.

An unknown commit result retries the same transaction while retaining the writer
coordinator. Exhausting that budget revokes the tenure with `LeaseLost`, preventing
later work from overtaking an uncertain result. Local cancellation/cleanup does
not prove server abortion; an unresolved server transaction may live until its
server lifetime limit, and fencing remains the safety mechanism. Reacquisition
requires a new fence before replay.

The caller must own the current lifecycle phase/epoch reservation, cancel old
readers/work after loss, and arrange renewal/retry scheduling. Source streams and checkpoints are now available through
[`RunSource`](source.md). [`Run` / `Refresh`](refresh.md) provide full baseline
and history recovery; [document isolation and offline repair](errors.md) are
implemented. [Engine](lifecycle.md) supplies automatic lifecycle, renewal and
health. A direct `Apply`
performs no checkpoint and cannot establish that a full view is ready.

Validation is on MongoDB 8.0.32 replica set and mongos with Go driver v2.9.2.
[Scenario evidence](conformance.md) is the record of tested scope, including
elections, rolling patches and the claimed 8.0 conformance limits. Batch-size
error codes 10334, 257 and 388 come from the [MongoDB 8.0 error-code definitions](https://raw.githubusercontent.com/mongodb/mongo/v8.0/src/mongo/base/error_codes.yml).
