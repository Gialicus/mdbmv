# Baseline and refresh

`Tenure.Run(ctx)` maintains a complete baseline and source/lookup streams for an
acquired tenure. Setup must have completed. The caller owns acquisition, periodic
`Renew` and `Release`; this API does not start an engine lifecycle or expose
health. It borrows the database/client. It is mutually exclusive with `RunSource`,
`RunStreams` and another `Run` on the same tenure. Public `Apply` is rejected while
`Run` owns materialization; refresh and incremental batches use the internal
fenced coordinator.

On leadership, `fullRefreshOnLeadership` defaults to true. When false, a complete
compatible baseline can resume. Uninitialized positions, `needsRefresh`, an
interrupted phase, or history loss always require a full-view rebuild.

`Tenure.Refresh(ctx)` submits one explicit rebuild to an active `Run` and waits
until its durable completion. Requests are serialized, each with its own rebuild;
waiting callers retain their own contexts, without an internal unbounded request
queue. Calling it without `Run` returns the per-tenure `NotRunning` error. After
admission, failures use `RefreshFailed` with a structured cause. Canceling the
call stops waiting but leaves `Run` in charge of safely finishing/recovering that
rebuild. Cancel `Run` to interrupt processing itself.

The prepare transaction increments `refreshGeneration` and every stream's resume
generation atomically, sets `needsRefresh`, and resets all positions/revisions.
The acknowledged prepare session provides the BSON operation-time boundary; a
second fenced transaction records it in the lease and all resume records. No
wall-clock timestamp or parsed resume token supplies this boundary.

Streams open source first, then distinct lookups. During scan and reconciliation,
each stages at most **one** raw event, with driver batch size **one**. The reader
waits for acknowledgment before fetching again. This deliberately conservative
implementation remains within `maxInFlightEvents`, even at capacity one; it may
use less concurrency/prefetch than the configured upper bounds. Normal source
processing here applies one event per snapshot. `RunSource`/`RunStreams` retain
their existing source coalescing path.

The source and then the output are scanned using ascending `_id` index cursors
under simple collation, with majority causal reads at least as new as the
boundary. Each cursor batch contains one projected ID and each guarded
recomputation handles one ID, within both configured work/batch bounds. Scans
span BSON type boundaries, including explicit null. Reconciliation recomputes
existing source identities and deletes orphaned output. Each batch commits
separately: readers can see partial output throughout rebuilding.

Catch-up pauses each reader, settling any bounded poll in flight, and captures
its staged event or an empty cut. It applies/checkpoints those finite cuts
without debounce/throttle, then clears the durable refresh marker. Zero-event
cuts retain their safe operation-time positions. Ordinary processing resumes on
the **same cursors**; subsequently delivered events remain backlog. A full raw
slot cannot prevent scanning from finishing. Lease renewal remains available
between transactions and cannot publish ready during an incomplete refresh.

Every transition and refresh batch checks the expected refresh generation and
phase inside the fenced transaction. A new tenure restarts an interrupted scan
from a new boundary, rather than resuming a partial cursor. History loss in any
stream restarts all stream generations atomically. Infrastructure failures use
bounded retry rounds and fresh whole-refresh attempts. Exhausting a round fails
an explicit call and schedules an interruptible automatic attempt after backoff.
An unresolved commit outcome revokes the tenure; a later transaction cannot
pass it. Counter exhaustion fails closed with `CounterExhausted`.

Canceling `Run` or losing/releasing the lease cancels polling, capacity waits and
queries, joins all workers, and closes their cursors with separate finite cleanup
contexts. Durable markers and positions cover unfinished work. The caller's
client remains usable.

A safely attributed oversized singleton can be durably dead-lettered, allowing
refresh to complete with an observable completeness exception. Refresh also
scans unresolved dead-letter identities during reconciliation, including deleted
source IDs with no old output, and resolves their episodes on success.
Unattributed, infrastructure and safety failures cannot become successful
refreshes. See
[failure handling](errors.md).
[Engine](lifecycle.md) supplies complete lifecycle admission/shutdown, cached
health/metrics and automatic lease renewal around this per-tenure API.
Engine failover/rolling-patch evidence is in [deployment testing](deployment-testing.md).

Integration tests exercise real MongoDB replica-set and mongos fixtures. Crash
scenarios cancel/join all workers after acknowledged durable commits, release
the preserved lease, and acquire a new tenure. They demonstrate loss of volatile
state and restart behavior; they do not kill an OS process.
