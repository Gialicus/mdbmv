package mdbmv

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

var errViewDrained = errors.New("accepted view work drained")

type refreshRequest struct {
	result   chan error
	shutdown <-chan struct{}
}
type viewRun struct {
	requests chan refreshRequest
	done     chan struct{}
}

// Run maintains a complete baseline and all observed streams for this tenure.
// It owns refresh/recovery and workers; the caller still owns lease renewal.
// Cancellation joins every worker. The borrowed MongoDB client stays open.
func (t *Tenure) Run(ctx context.Context) error {
	err := t.processStreams(ctx, func(ctx context.Context) error {
		run := &viewRun{requests: make(chan refreshRequest), done: make(chan struct{})}
		t.writer.mu.Lock()
		t.viewRun = run
		t.writer.mu.Unlock()
		refresh := t.writer.config.Options.FullRefreshOnLeadership
		var pending *refreshRequest
		var attempt int64
		for {
			if t.draining() && pending == nil {
				return errViewDrained
			}
			var err error
			epochCtx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			completed := make(chan error, 1)
			go func(force bool) { done <- t.viewEpoch(epochCtx, force, completed) }(refresh)
		selectEpoch:
			for {
				requests := run.requests
				if pending != nil {
					requests = nil
				}
				select {
				case <-completed:
					attempt = 0
					if pending != nil {
						pending.result <- nil
						pending = nil
					}
					refresh = false
				case request := <-requests:
					if request.shutdown != nil {
						if _, err := t.refreshAdmission(request.shutdown); err != nil {
							request.result <- err
							continue
						}
					}
					cancel()
					retiredErr := classifySourceError(<-done)
					if processingFailurePriority(retiredErr) == 3 {
						if errors.Is(retiredErr, errGuardExhausted) {
							retiredErr = t.refreshCounterFailure(ctx)
						}
						request.result <- setupError(RefreshFailed, "retired stream has a safety failure", retiredErr)
						return retiredErr
					}
					pending = &request
					attempt = 0
					refresh = true
					break selectEpoch
				case err = <-done:
					cancel()
					// A completed refresh wins even if a reader fails immediately afterwards.
					select {
					case <-completed:
						if pending != nil {
							pending.result <- nil
							pending = nil
						}
						refresh = false
						attempt = 0
					default:
					}
					if errors.Is(err, errViewDrained) {
						return errViewDrained
					}
					if t.draining() {
						if err == nil {
							err = setupError(RefreshFailed, "epoch stopped during drain", nil)
						}
						return err
					}
					err = classifySourceError(err)
					if errors.Is(err, errGuardExhausted) {
						err = t.refreshCounterFailure(ctx)
						if pending != nil {
							pending.result <- setupError(RefreshFailed, "refresh counter exhausted", err)
						}
						return err
					}
					if ctx.Err() != nil {
						err = preferProcessingFailure(ctx.Err(), err)
						if pending != nil {
							pending.result <- setupError(RefreshFailed, "refresh interrupted", err)
						}
						return err
					}
					var public *Error
					if errors.As(err, &public) && public.Code != SetupFailed {
						if public.Code != RefreshRequired {
							if pending != nil {
								pending.result <- setupError(RefreshFailed, "refresh did not complete", err)
							}
							return err
						}
						refresh = true
					} else {
						attempt++
						if attempt >= t.writer.config.Options.FlushAttemptLimit {
							if pending != nil {
								pending.result <- setupError(RefreshFailed, "refresh retry round exhausted", err)
								pending = nil
							}
							t.runtimeEvent("retry_exhausted", "", "retry_round_total", 1)
							waitErr := t.runtimeRetry(func() error {
								timer := time.NewTimer(time.Duration(t.writer.config.Options.RetryMaxMs) * time.Millisecond)
								select {
								case <-timer.C:
								case <-ctx.Done():
									timer.Stop()
									return ctx.Err()
								}
								return nil
							})
							if waitErr != nil {
								return waitErr
							}
							attempt = 0
						} else if delayErr := t.runtimeRetry(func() error { return writerBackoff(ctx, t.writer.config.Options, attempt-1) }); delayErr != nil {
							return delayErr
						}
					}
					break selectEpoch
				case <-ctx.Done():
					cancel()
					err = preferProcessingFailure(ctx.Err(), classifySourceError(<-done))
					if errors.Is(err, errGuardExhausted) {
						err = t.refreshCounterFailure(ctx)
					}
					if pending != nil {
						pending.result <- setupError(RefreshFailed, "refresh interrupted", err)
					}
					return err
				}
			}
		}
	})
	if errors.Is(err, errViewDrained) {
		if t.runtime != nil {
			t.runtime.drainOnce.Do(func() { close(t.runtime.drained) })
		}
		return nil
	}
	return err
}

func (t *Tenure) refreshCounterFailure(ctx context.Context) error {
	// Retain the already-known failure even if cancellation races the retry's
	// admission check and prevents any durable broken-state persistence.
	known := setupError(BrokenView, "CounterExhausted", errGuardExhausted)
	err := t.retrySource(ctx, func() error { return errGuardExhausted }, nil)
	return preferProcessingFailure(err, known)
}

// Refresh requests a full rebuild from the active Run and waits for its durable
// completion. Cancellation stops waiting; Run retains ownership of the rebuild.
func (t *Tenure) Refresh(ctx context.Context) error { return t.refresh(ctx, nil) }

func (t *Tenure) refresh(ctx context.Context, shutdown <-chan struct{}) error {
	run, err := t.refreshAdmission(shutdown)
	if err != nil {
		return err
	}
	if run == nil {
		if shutdown != nil {
			return setupError(NotLeader, "view runner is not active", nil)
		}
		return setupError(NotRunning, "Run must be active before Refresh", nil)
	}
	request := refreshRequest{result: make(chan error, 1), shutdown: shutdown}
	select {
	case run.requests <- request:
	case <-shutdown:
		return setupError(ShuttingDown, "refresh was queued at shutdown", nil)
	case <-run.done:
		select {
		case <-shutdown:
			return setupError(ShuttingDown, "engine is stopping", nil)
		default:
		}
		if shutdown != nil {
			return setupError(NotLeader, "view runner stopped before admission", nil)
		}
		return setupError(NotRunning, "Run stopped", nil)
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-request.result:
		return err
	case <-run.done:
		select {
		case err := <-request.result:
			return err
		default:
			return setupError(RefreshFailed, "Run stopped before refresh completed", nil)
		}
	case <-ctx.Done():
		return setupError(RefreshFailed, "refresh wait canceled", ctx.Err())
	}
}

func (t *Tenure) refreshRequired(ctx context.Context) (bool, error) {
	w := t.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := t.sourceAuthority(); err != nil {
		return false, err
	}
	if err := w.compatible(ctx); err != nil {
		return false, err
	}
	bounded, cancel := context.WithTimeout(ctx, w.store.timeout)
	defer cancel()
	var lease bson.Raw
	if err := w.store.db.Collection(leasesCollection).FindOne(bounded, t.filter(true)).Decode(&lease); err != nil {
		return false, err
	}
	required := lease.Lookup("needsRefresh").Boolean() || lease.Lookup("refresh", "phase").StringValue() != "none"
	for _, name := range observedCollections(w.config) {
		r, err := t.writer.readStreamResume(bounded, name)
		if err != nil {
			return false, err
		}
		required = required || r.Lookup("position", "kind").StringValue() == "uninitialized"
	}
	return required, nil
}

// The receiver repeats this check after a queued send. Sending a request is not
// admission: a canceled previous caller may leave its rebuild running.
func (t *Tenure) refreshAdmission(shutdown <-chan struct{}) (*viewRun, error) {
	if stopRequested(shutdown) {
		return nil, setupError(ShuttingDown, "engine is stopping", nil)
	}
	t.writer.mu.Lock()
	err := t.sourceAuthority()
	run := t.viewRun
	t.writer.mu.Unlock()
	if stopRequested(shutdown) {
		return nil, setupError(ShuttingDown, "engine is stopping", nil)
	}
	if shutdown != nil && err != nil {
		if errorCode(err) == LeaseLost {
			return nil, setupError(NotLeader, "local tenure lost authority before admission", err)
		}
		return nil, setupError(BrokenView, "view requires operator repair", err)
	}
	return run, err
}
