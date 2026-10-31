# Source processing

Ticket 04 adds `tenure.RunSource(ctx) error` to the [fenced writer](writer.md).
It owns one source change stream, one reader and one flush loop. The caller owns
lease renewal, acquisition refresh policy (including `fullRefreshOnLeadership`),
and the outer lifecycle. Only one call may run per tenure;
a concurrent call returns `SourceAlreadyRunning`.

Processing requires a complete baseline: `needsRefresh: false`, refresh phase
`none`, and a source position of `operationTime` or `resumeAfter`. Otherwise it
returns `RefreshRequired`. Setup alone leaves refresh required. Use `Tenure.Run(ctx)` for baseline
construction and history-loss recovery ([refresh contract](refresh.md)); there is no supported
production shortcut that manually clears refresh state. Integration fixtures use
an empty source at a recorded operation-time boundary solely to test this slice.
`RunSource` does not maintain a view when lookup data changes. Ticket 05 adds
the `RunStreams` boundary described below.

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
drain deadlines, health, metrics and lifecycle arbitration are supplied by
[Engine](lifecycle.md).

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
| Proven oversized singleton | Separate fenced dead-letter transaction before checkpoint; retain the decision across persistence retries. See [error mapping](errors.md). |
| Unattributed singleton error | Infrastructure retry; never authorize checkpoint or arbitrary dead-letter creation. |

This is source-processing evidence, not full-engine conformance. In particular,
the fixtures verify a paused lookup shard with source and output on another shard,
but cannot certify replica elections or rolling upgrades; see the
[scenario report](conformance.md).

## Lookup processing (ticket 05)

`Tenure.RunStreams(ctx)` runs the source and one stream per distinct lookup
collection, opening them in configuration order after the source opens.
It is mutually exclusive with `RunSource` on the same tenure. Callers still own
renewal and must use a completed baseline; `Run` additionally owns its construction. This per-tenure boundary does not establish full-engine conformance.

A lookup handler retains one event until successful enumeration, application and
checkpoint. Repeated aliases of the same collection share a stream; enumeration
uses the union of their local-field relations with literal BSON equality and
simple collation. A null foreign ID completes without enumerating source IDs.
The majority source query uses a causal session advanced to at least the event's
clusterTime and the writer's prior causal bound.

The enumeration cursor requests batches of at most `maxBufferSize` IDs, with
only `_id` projected. The current ID is applied before advancing the cursor;
there is no accumulated visited set or additional copied block. Each transaction
applies one ID, allowing other streams to acquire the writer coordinator between
transactions. Each lookup stream independently retains at most `streamBatchSize`
raw events across driver prefetch and its active handler; that configured batch
is at most `maxInFlightEvents`. Source buffer accounting remains as above.
Bounds count items and also remain subject to MongoDB message/BSON limits.

A query failure leaves the event token uncommitted and restarts enumeration from
the beginning. Applied output can be visible before the lookup checkpoint and
can replay. Checkpoints use the observed collection's own generation/revision,
fenced transaction and logical commit ID. Cancellation stops all workers, joins
them and closes cursors; this per-tenure boundary does not implement lifecycle
drain. An interrupted event replays from its durable position.

Integration tests cover capacity one, zero/null/one/many matches, alias union
with overlapping matches, actual cursor invalidation after the first applied
block, unchanged checkpoints before exhaustion, volatile-worker cancellation
and restart, concurrent relation changes, and lookup drop. Crash simulation
cancels and joins all workers before restarting the same tenure; it demonstrates
loss of volatile state and durable replay, not OS process termination.
See [scenario evidence](conformance.md) and [review](reviews/ticket05.md).
