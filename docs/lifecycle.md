# Engine lifecycle and observation

The zero value `mdbmv.Engine` is usable. `Start(ctx, database, configs, observer)`
validates/copies configuration, completes Setup and read-only compatibility checks,
then launches per-view acquisition, observation, renewal and Run tasks. It returns
before baselines are ready. The context bounds startup; use Stop to end the
launched lifecycle. The database and its client remain borrowed.

```go
var engine mdbmv.Engine
if err := engine.Start(ctx, database, configs, nil); err != nil {
    return err
}
snapshot := engine.Health()
_ = snapshot.Ready
if err := engine.RefreshFullView(ctx, "orders_mv"); err != nil {
    // Admission errors have stable codes; admitted failures use RefreshFailed.
    return err
}
return engine.Stop(ctx, nil)
```

Start/stop transitions are serialized. A start during startup awaits that result
and returns AlreadyStarted on success; a running start returns AlreadyStarted.
Stop during startup awaits startup first. Concurrent stops share the first
caller's options and result. Start during stop waits and starts a fresh lifecycle
with a new instance ID, including after a failed drain. A stop after completed
shutdown is a successful no-op. Failed startup launches no workers.

Refresh requests serialize per view and recheck shutdown, configured name,
broken state, then local leadership. Queued requests fail with ShuttingDown at
shutdown; an already admitted request is drain work. Canceling a refresh caller
stops its wait; Run retains the admitted rebuild.

## Shutdown

`Stop(ctx, nil)` drains with a 30 second deadline. `StopOptions{Timeout: d}` sets
an explicit nonnegative duration; zero means an immediate deadline.
`StopOptions{Force: true}` skips drain. Context cancellation shortens a normal
drain but does not skip task joining and cleanup.

Normal stop freezes intake, discards driver-prefetched unaccepted events, and
finishes accepted source events, accepted lookup enumeration and admitted refresh.
Debounce/throttle waits wake immediately; renewal continues during drain. On
failure/deadline, cancellation abandons volatile work for durable replay. Forced
stop never advances a position merely because it discards work.

Cursor/session cleanup and conditional releases share an additional budget of
twice the largest configured operation timeout. Each view joins its workers
before release; cleanup runs independently across views. Release errors leave
leases for natural expiry. ShutdownFlushFailed wins over cleanup errors, which
remain in its structured cause. Otherwise cleanup errors return
ShutdownCleanupFailed. All tasks are joined before Stop returns; the caller's
client stays usable. Cleanup diagnostics retain at most 16 errors per view,
without skipping independent cleanup attempts.

## Cached health

Health returns independent snapshots without database calls or writer locks.
Before first startup it has a nil instance ID, false live/ready, and no views.
After shutdown it preserves diagnostics with live/ready false and LastStopError.
Pointer fields represent nullable observations; dead-letter counts are nil until
successfully observed. Stream counts include accepted/reserved source work and
resident fan-out batches, including detached work through checkpoint completion.

Observations use majority reads and MongoDB `$$NOW` for expiry, heartbeat and
stall checks. A sample expires after the smaller of two renewal intervals or its
server-observed remaining lease lifetime. Its monotonic deadline starts before
the request, so request latency cannot extend authority. Failed observations do
not refresh that deadline. A no-holder sample has no healthy-holder assertion.
Leader readiness also requires local tenure, complete baseline, active mode and
all cursors open. Standby readiness requires fresh healthy holderReady state;
a stalled holder is diagnostic and never authorizes acquisition. Idle periods
have no expected progress; renewal initializes a newly runnable progress window.
Counts and observations refresh on the renewal cadence, subject to availability.

## Observer

Implement `Observer.TryEmit(Event)` or use `ObserverFunc`. The sink must return
promptly. The engine catches sink panics and uses one dispatcher with a bounded
128-event channel; full queues drop observations. Callbacks run outside
correctness locks and may read Health. Delivery is best effort and is separate
from checkpoint durability. Stop joins the dispatcher and emits its final
shutdown result. An indefinitely blocked caller sink violates the sink contract.

Event kinds include lifecycle, role, lease_acquired, lease_lost, stream_reopen,
retry_exhausted, state_failure, namespace_failure, refresh_phase, fanout_block, fanout_completed,
checkpoint, dead_letter, dead_letter_resolved, work, health, and shutdown.
Phase names use the persisted refresh vocabulary. Labels are limited to configured
view/collection, closed roles, phases, and error/outcome codes; no raw document
IDs, tokens, credentials, payloads or diagnostic messages are included.

Metrics: pending_ids, in_flight_events, fanout_ids_total, checkpoint_total,
retry_round_total, refresh_total, dead_letter_total, unresolved_dead_letters,
stalled_holder, over_capacity_catchup_total. Values are counts, except
stalled_holder (0/1). Total events are increments; work/dead-letter/stall samples
are gauges. This implementation's single-event staging avoids over-capacity
catch-up; that counter stays zero. Observer totals can lose observations and
must not be interpreted as durable accounting.
