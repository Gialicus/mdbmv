# Source processing

Ticket 04 adds `tenure.RunSource(ctx) error` to the [fenced writer](writer.md).
It owns one source change stream, one reader and one flush loop. The caller owns
lease renewal, acquisition refresh policy (including `fullRefreshOnLeadership`),
and the outer lifecycle. Only one call may run per tenure;
a concurrent call returns `SourceAlreadyRunning`.

Processing requires a complete baseline: `needsRefresh: false`, refresh phase
`none`, and a source position of `operationTime` or `resumeAfter`. Otherwise it
returns `RefreshRequired`. Setup alone leaves refresh required. Baseline
construction and history-loss recovery belong to ticket 06; there is no supported
production shortcut that manually clears refresh state. Integration fixtures use
an empty source at a recorded operation-time boundary solely to test this slice.
Lookup notifications and cross-stream fairness are added by ticket 05; running
only the source stream does not maintain a view when lookup data changes.

The stream opens at the exact durable timestamp/token, using an empty pipeline,
simple collation and the configured `streamBatchSize`. Tokens remain opaque raw
BSON; the event's `_id`, `documentKey._id` and `clusterTime` are copied without
JSON conversion. `fullDocument` is never a patch. Automatic driver resume is
permitted while the application retains all ordered work. An explicit reopen
cancels and joins the old reader and discards its complete volatile epoch before
rereading compatible durable state. It never opens at the current wall-clock time.

Pending IDs deduplicate by BSON type and exact value bytes. Detaching creates a
new generation: a later event for the same ID cannot alter or be removed with the
snapshot. Pending plus detached IDs consume at most `maxBufferSize` slots. A
snapshot holds its slots until its checkpoint is acknowledged. At capacity, the
reader holds its current event and waits; no buffer mutex is held during that
wait or during database operations. The configured driver batch is at most
`maxInFlightEvents`; only one handler owns an event, and another batch is fetched
only after its predecessor is consumed. Raw `Current` is released after
publication. Batch buffers contain only selected IDs/tokens/timestamps, not source
document payloads. Bounds count items, subject also to MongoDB BSON/message limits.

For each pending generation, scheduling uses exactly
`max(C + throttle, min(L + debounce, F + maxWait))`, omitting throttle before the
first acknowledged checkpoint. `F`, `L`, and `C` use Go monotonic time.
`maxWaitMs` caps debounce extension and cannot override throttle. Batch completion
alone does not update `C`. The tenure retains `C` across reader reopen and
cancel/restart, and a successful checkpoint resets reader-recovery retry rounds.

A snapshot applies all its batches before checkpointing. Each transaction starts
with the lease guard and checks the expected durable source generation/revision
and completed refresh phase. The writer transfers the maximum event/previous
transaction operation time into the next causal session. Output batches may be
visible before their prefix checkpoint and replay after interruption.

Checkpoint transactions match the complete identity, schema, fingerprint,
generation and revision. They persist the opaque event token, increment Int64
revision, retain one logical `commitId` across retries, and update lease progress.
On mismatch, the transaction aborts and majority state is read outside its session.
A matching generation/fingerprint and own `commitId` prove success. Other valid
state invalidates the epoch and reopens from durable state; missing or malformed
records return `StateMismatch` and are never recreated. Counter exhaustion fails
closed as `CounterExhausted`.

Unknown commit outcomes retry the same transaction under the writer coordinator.
Exhausted resolution revokes the tenure; later work cannot overtake uncertainty.
An infrastructure retry round uses `flushAttemptLimit` and jittered backoff; after
exhaustion, the same snapshot waits `retryMaxMs` and starts another round. No
infrastructure failure advances a prefix or creates a dead letter.

Cancellation joins the reader, closes the cursor with a separate bounded context,
and returns without draining volatile work. Durable replay covers that work.
Release, local lease loss and same-writer reacquisition cancel old readers and
wake capacity/scheduling waits. A delayed terminal error from a retired tenure
cannot publish broken state or revoke the newly acquired tenure. The borrowed client remains usable. Engine-wide
drain deadlines, health, metrics and lifecycle arbitration belong to ticket 08.

## Error mapping for this slice

Driver labels take precedence over server-code document attribution. MongoDB's
[error-code reference](https://www.mongodb.com/docs/manual/reference/error-codes/)
distinguishes history loss (286) from generic fatal stream errors (280).

| Trigger | Result |
| --- | --- |
| TransientTransactionError | Retry complete transaction, retaining the snapshot. |
| UnknownTransactionCommitResult, commit network/timeout uncertainty | Retry same commit; unresolved budget exhaustion loses tenure. |
| Network/selection/timeouts, stepdown, unknown unattributed failures | Repeated infrastructure retry rounds; retain unfinished work. |
| 286 ChangeStreamHistoryLost | `RefreshRequired`; never clear or fabricate a position. |
| 260 InvalidResumeToken / 280 ChangeStreamFatalError | `StateMismatch`; preserve position, require repair. |
| 13/18 authorization; 2/9/20/72/73/115 unsupported request/namespace/options | `StateMismatch`, sticky local broken state and fenced durable broken persistence when possible. |
| 26 NamespaceNotFound; drop/rename/dropDatabase/invalidate event | `ObservedNamespaceChanged`, broken, no checkpoint through the event. |
| Mutation missing ID, token or clusterTime | `MalformedChangeEvent`, broken. Explicit null IDs are valid. |
| Unknown event operation | `UnsupportedChangeEvent`, broken. |
| Size-rejected multi-ID batch | Split into smaller transactions without checkpointing early. |
| Potential document failure isolated to one ID | Retain uncheckpointed work; ticket 07 adds poison/dead-letter policy. |

This is source-processing evidence, not full-engine conformance. In particular,
the fixtures verify a paused lookup shard with source and output on another shard,
but cannot certify replica elections or rolling upgrades; see the
[scenario report](conformance.md).
