package mdbmv

import (
	"context"
	"sync"
	"time"
)

// Observer must return promptly. Panics are isolated; delivery is best effort.
type Observer interface{ TryEmit(Event) }
type ObserverFunc func(Event)

func (f ObserverFunc) TryEmit(e Event) { f(e) }

// Event has closed metric labels and contains no IDs, tokens or payloads.
// Metric values are counts, except stalled_holder (0/1).
type Event struct {
	Phase      string
	Kind       string
	ViewName   string
	Collection string
	Role       string
	Outcome    string
	Metric     string
	Value      int64
}

func (c *engineCycle) emit(event Event) {
	select {
	case c.events <- event:
	default:
	}
}
func (c *engineCycle) observeEvents() {
	defer close(c.observerDone)
	for {
		select {
		case <-c.ctx.Done():
			return
		default:
		}
		select {
		case <-c.ctx.Done():
			return
		case event := <-c.events:
			if c.observer != nil {
				func() { defer func() { _ = recover() }(); c.observer.TryEmit(event) }()
			}
		}
	}
}

type runtimeStream struct {
	open              bool
	generation        int64
	pending, inFlight int
	fanout            bool
	runnable          bool
}
type runtimeView struct {
	mu              sync.Mutex
	streams         map[string]runtimeStream
	refreshing      bool
	authorized      bool
	brokenReason    string
	retrying        int
	drain           chan struct{}
	intakeStop      <-chan struct{}
	drained         chan struct{}
	drainOnce       sync.Once
	draining        bool
	emit            func(Event)
	name            string
	cleanupDeadline time.Time
	cleanupErrors   []error
}

func newRuntimeView(config NormalizedConfig, emit func(Event)) *runtimeView {
	r := &runtimeView{streams: make(map[string]runtimeStream), drain: make(chan struct{}), drained: make(chan struct{}), emit: emit, name: config.ViewName}
	for _, name := range observedCollections(config) {
		r.streams[name] = runtimeStream{}
	}
	return r
}
func (r *runtimeView) beginDrain() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.draining {
		r.draining = true
		close(r.drain)
	}
}
func (r *runtimeView) event(kind, collection, metric string, value int64) {
	r.emit(Event{Kind: kind, ViewName: r.name, Collection: collection, Metric: metric, Value: value})
}
func (t *Tenure) streamRuntime(name string, update func(*runtimeStream)) {
	if t.runtime == nil {
		return
	}
	r := t.runtime
	r.mu.Lock()
	s := r.streams[name]
	update(&s)
	r.streams[name] = s
	pending, inflight := s.pending, s.inFlight
	r.mu.Unlock()
	r.event("work", name, "pending_ids", int64(pending))
	r.event("work", name, "in_flight_events", int64(inflight))
}
func (t *Tenure) runtimeEvent(kind, collection, metric string, value int64) {
	if t.runtime != nil {
		t.runtime.event(kind, collection, metric, value)
	}
}
func (t *Tenure) drainSignal() <-chan struct{} {
	if t.runtime == nil {
		return nil
	}
	return t.runtime.drain
}
func (t *Tenure) draining() bool {
	select {
	case <-t.drainSignal():
		return true
	default:
		return false
	}
}
func (t *Tenure) cleanupContext() (context.Context, context.CancelFunc) {
	if t.runtime != nil {
		return t.runtime.cleanupContext(t.writer.store.timeout)
	}
	return context.WithTimeout(context.Background(), t.writer.store.timeout)
}
func (r *runtimeView) cleanupContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	r.mu.Lock()
	deadline := r.cleanupDeadline
	r.mu.Unlock()
	if !deadline.IsZero() {
		return context.WithDeadline(context.Background(), deadline)
	}
	return context.WithTimeout(context.Background(), timeout)
}
func (t *Tenure) cleanupError(err error) {
	if t.runtime != nil {
		t.runtime.cleanupError(err)
	}
}
func (r *runtimeView) cleanupError(err error) {
	if err != nil {
		r.mu.Lock()
		if len(r.cleanupErrors) < 16 {
			r.cleanupErrors = append(r.cleanupErrors, err)
		}
		r.mu.Unlock()
	}
}
func (r *runtimeView) summary() LeaseSummary {
	r.mu.Lock()
	defer r.mu.Unlock()
	summary := LeaseSummary{Ready: r.authorized && !r.refreshing && r.retrying == 0 && !r.draining}
	open := 0
	for _, s := range r.streams {
		if s.open {
			open++
		}
		summary.WorkPending = summary.WorkPending || s.inFlight > 0
		summary.ProgressExpected = summary.ProgressExpected || s.runnable
	}
	summary.WorkPending = summary.WorkPending || r.refreshing
	summary.ProgressExpected = (summary.ProgressExpected || r.refreshing) && r.retrying == 0
	summary.Ready = summary.Ready && open == len(r.streams)
	return summary
}

func configFromNormalized(n NormalizedConfig) Config {
	o := n.Options
	return Config{ViewName: n.ViewName, Source: n.Source, Lookups: n.Lookups, Options: &Options{
		DebounceMs: &o.DebounceMs, ThrottleMs: &o.ThrottleMs, MaxWaitMs: &o.MaxWaitMs, MaxBufferSize: &o.MaxBufferSize, MaxInFlightEvents: &o.MaxInFlightEvents, StreamBatchSize: &o.StreamBatchSize, FlushTransactionBatchSize: &o.FlushTransactionBatchSize, LockTtlSeconds: &o.LockTtlSeconds, LockRenewIntervalMs: &o.LockRenewIntervalMs, OperationTimeoutMs: &o.OperationTimeoutMs, RetryMinMs: &o.RetryMinMs, RetryMaxMs: &o.RetryMaxMs, FlushAttemptLimit: &o.FlushAttemptLimit, PoisonRetries: &o.PoisonRetries, FullRefreshOnLeadership: &o.FullRefreshOnLeadership}}
}

func (r *runtimeView) isDraining() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.draining }

func (t *Tenure) runtimeRetry(wait func() error) error {
	if t.runtime != nil {
		t.runtime.mu.Lock()
		t.runtime.retrying++
		t.runtime.mu.Unlock()
		defer func() { t.runtime.mu.Lock(); t.runtime.retrying--; t.runtime.mu.Unlock() }()
	}
	return wait()
}

func (t *Tenure) intakeStopped() bool {
	if t.draining() {
		return true
	}
	if t.runtime != nil {
		select {
		case <-t.runtime.intakeStop:
			return true
		default:
		}
	}
	return false
}
