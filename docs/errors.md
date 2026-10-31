# Failure handling and operator recovery

Contract: specification revision 2, §12 and Appendix B. Ticket 07 verification
is recorded in [conformance](conformance.md).

## Document isolation

A batch with a document-attributed failure aborts before isolation. Smaller
transactions recompute current source state with the same causal bound and
originating stream. A failed singleton is handled in a separate fenced,
majority-committed dead-letter transaction. Its previous output is retained.
A failed dead-letter write leaves the stream prefix uncommitted. Incremental
work retains its isolated handling decision within that bounded batch between
retries; retry waits release the writer coordinator for lease renewal. Fan-out
retains and finishes that singleton before advancing its enumeration cursor.
There is no tenure-global set of failed IDs or poison counters. A refresh epoch
can be discarded and safely replayed after failure.

`ProjectionTooLarge` means the final encoded output exceeds 16 MiB; it can be
dead-lettered immediately after singleton isolation. The fixed projection
language currently has no server-code mapping that safely establishes `UnknownDocument`. Unfamiliar server failures remain infrastructure
failures and never authorize checkpoint advancement. The §12 `poisonRetries`
policy applies only after reproducible data dependence has been established;
this implementation does not infer that from arbitrary singleton errors or
claim synthetic UnknownDocument isolation coverage.

Episodes hash the exact BSON type byte and value bytes, with the view, originating
collection and stable error class, using specification §12.3. Messages are stored
as null so no source payload, credentials or server diagnostic text is persisted.
`attempts` is the maximum observed consecutive failure count, never an increment
per replay. Successful application or deletion resolves all database-equivalent
source IDs across originating streams and error classes. Records are retained;
a failing replay can reopen a resolved episode. Refresh retries failed IDs,
including unresolved dead-letter identities absent from both source and output.

## Classification precedence

Transaction labels and network/timeout errors take precedence over document
attribution. Classifications never depend on diagnostic message text. The pinned
server's [error-code definitions](https://github.com/mongodb/mongo/blob/r8.0.32/src/mongo/base/error_codes.yml)
and the [driver error interface](https://pkg.go.dev/go.mongodb.org/mongo-driver/v2@v2.9.2/mongo#ServerError)
are the code/label sources; operation origin is an engine responsibility.

[Engine](lifecycle.md) exposes cached health snapshots and observer metrics.

| Origin / structured code or label | Outcome |
| --- | --- |
| Any: `TransientTransactionError` | Retry transaction; never increment poison count. |
| Commit: `UnknownTransactionCommitResult`, network/timeout | Retry the same commit; revoke tenure on unresolved outcome. |
| Any: driver network/timeout; codes 6, 7, 24, 50, 89, 91, 112, 189, 244, 251, 262, 10107, 11600, 11602, 13435 | Infrastructure retry; retain prefix, never dead-letter an arbitrary ID. |
| Stream: 286 | Full-view history recovery. |
| Any: 13, 18, 2, 9, 20, 22, 59, 66, 72, 73, 115, 121, 168, 260, 280, 11000, 15999, 17124, 40324, without overriding retry labels | `StateMismatch`; local and, while fenced, durable broken state. Initialization duplicate-key adoption remains setup-specific. |
| Any: 26; observed drop/rename/dropDatabase/invalidate | `ObservedNamespaceChanged`; broken without checkpointing the event. |
| Internal guard/output/dead-letter mutation: 10334 | `StateMismatch`; malformed/oversized internal request. |
| Projection read: 17124, without overriding labels or transport failure | `StateMismatch`: the engine emits no `$size` operator; this error cannot safely be attributed to a source ID. |
| Locally encoded final projection > 16 MiB | `ProjectionTooLarge`; isolate singleton, then dead-letter. A generic aggregate 10334 alone is insufficient to identify an oversized final output. |
| Batch limit: 10334 in an unattributed projection read, 257, 388 | Split multi-ID batch; singleton remains uncommitted unless independently attributed. |
| Missing/malformed durable record, incompatible index/profile, input UUID mismatch, BSON preservation defect | Broken with the specific compatibility/state code. |
| Missing documentKey/clusterTime, unknown operationType | `MalformedChangeEvent` / `UnsupportedChangeEvent`; broken. |
| Any unknown code | Infrastructure retry; no automatic poison classification. |

Retries use bounded rounds and monotonic jittered delays. `Run` / `RunStreams`
continue infrastructure retry rounds without abandoning events. `Apply` is a
lower-level bounded call: its caller retains unresolved work and retries it.
`Refresh` reports `RefreshFailed` on an exhausted admitted round while `Run`
schedules recovery. Startup and shutdown keep their own finite budgets.
[Engine](lifecycle.md) exposes retrying mode and bounded observer reporting.

## Supported maintenance operation

`Repair(ctx, database, config, RepairOptions)` is an **offline** maintenance
operation. It does not run during normal processing or clear a Writer's known
local failure. No engine instance calls it automatically.

1. Stop **all** instances using the affected view and stop concurrent DDL. Retain
   a diagnostic copy of the lease, resume records, dead letters and error cause.
   Wait for an unconfirmed lease to expire. Repair refuses an unexpired lease,
   even when its `broken` flag is set.
2. Fix the diagnosed permissions, deployment, namespaces, unsupported indexes,
   or source data. Supply the same configuration/fingerprint. All required
   output/internal collections and records must already exist and be valid.
3. Read the broken lease's BSON Int64 `fence` and explicitly invoke:

   ```go
   err := mdbmv.Repair(ctx, database, config, mdbmv.RepairOptions{
       ExpectedFence: observedFence,
       RebindInputs: false,
   })
   ```

   If an input collection was deliberately dropped/recreated or replaced, review
   its contents and set `RebindInputs: true`. This explicitly adopts the current
   UUIDs of the configured source/lookup collections after ordinary collection,
   deployment and sharding validation. It never changes the fingerprint or the
   input collection names. With `false`, changed UUIDs refuse repair.
4. Repair validates the whole persisted view, all resume records and dead
   letters, required indexes, namespace profiles, supported server release and
   privileges. Its snapshot/majority transaction conditionally matches the
   expected broken fence and an expired lease, increases `fence`, `guardSeq` and
   `refreshGeneration`, clears broken state, expires/clears the holder, clears
   readiness/work summaries, and sets `needsRefresh: true`. For **every**
   configured stream it increases `resumeGeneration`, resets `revision` to zero,
   sets `position` to uninitialized and clears `lastCommitId`. It leaves output
   and diagnostic dead-letter records intact.
5. Restart using **new Writers** and normal `Acquire` / `Run`. Readiness requires
   successful full scan, reconciliation and catch-up; repair alone does not
   establish a baseline. A previously broken Writer stays locally broken.

Every operation has the configured finite timeout. A stale expected fence,
active lease, incompatible state, or exhausted Int64 counter refuses repair
without a partial reset. Counter exhaustion cannot be repaired by resetting or
lowering counters. Configuration/schema migration and reconstruction of missing
or malformed internal records are outside this operation: restore a compatible
backup or create a separately configured new view after an operator-reviewed
migration. Restart/configuration changes alone never migrate state.

A lost commit acknowledgment can mean maintenance committed even if `Repair`
returned an error. Keep instances stopped and inspect majority-durable state:
only the expected fence increased by one, all generations reset atomically,
`broken: false` and `needsRefresh: true` establish this repair's result. Do not
blindly rerun with a newly read fence or lower any counter.
