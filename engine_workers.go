package mdbmv

import (
	"context"
	"errors"
	"sync"
	"time"
)

func (c *engineCycle) launch() {
	go c.observeEvents()
	c.emit(Event{Kind: "lifecycle", Outcome: "starting"})
	c.emit(Event{Kind: "lifecycle", Outcome: "running"})
	for _, v := range c.views {
		go c.runView(v)
	}
}
func (c *engineCycle) runView(v *engineView) {
	defer close(v.done)
	o := v.writer.config.Options
	interval := time.Duration(o.LockRenewIntervalMs) * time.Millisecond
	timer := time.NewTimer(0)
	defer timer.Stop()
	var tenure *Tenure
	var runDone chan error
	var runCancel context.CancelFunc
	var terminal error
	stopping := false
	stop := c.stop
	finishRun := func() {
		if runDone != nil {
			runCancel()
			err := <-runDone
			terminal = preferProcessingFailure(terminal, err)
			runDone = nil
		}
	}
	defer finishRun()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-stop:
			stopping = true
			stop = nil
			if tenure == nil {
				return
			}
		case err := <-runDone:
			runCancel()
			runDone = nil
			terminal = v.writerFailure(err)
			c.stopMu.Lock()
			retiringForStop := stopRequested(c.stop)
			v.mu.Lock()
			if retiringForStop {
				v.terminal = err
			} else {
				v.terminal = terminal
				v.tenure = nil
			}
			v.mu.Unlock()
			c.stopMu.Unlock()
			if !retiringForStop {
				code := errorCode(err)
				if terminal != nil {
					kind := "state_failure"
					if code == ObservedNamespaceChanged {
						kind = "namespace_failure"
					}
					c.emit(Event{Kind: kind, ViewName: v.writer.config.ViewName, Outcome: string(code)})
					c.emit(Event{Kind: "role", ViewName: v.writer.config.ViewName, Role: "broken"})
				}
				c.emit(Event{Kind: "lease_lost", ViewName: v.writer.config.ViewName, Outcome: string(code)})
				if tenure != nil {
					cleanup, cancel := context.WithTimeout(c.ctx, v.writer.store.timeout)
					_ = tenure.Release(cleanup)
					cancel()
					tenure = nil
				}
			}

		case <-timer.C:
			tickStarted := time.Now()
			select {
			case <-c.stop:
				stopping = true
				stop = nil
			default:
			}
			if tenure == nil && terminal == nil && !stopping {
				var err error
				tenure, err = v.writer.Acquire(c.ctx, c.id)
				if err == nil {
					tenure.runtime = v.runtime
					v.runtime.mu.Lock()
					v.runtime.refreshing = true
					v.runtime.authorized = true
					v.runtime.mu.Unlock()
					v.mu.Lock()
					v.tenure = tenure
					v.terminal = nil
					v.mu.Unlock()
					c.emit(Event{Kind: "lease_acquired", ViewName: v.writer.config.ViewName})
					runDone, runCancel = launchTenure(c.ctx, tenure)
				} else {
					terminal = v.writerFailure(err)
					v.mu.Lock()
					v.terminal = terminal
					v.mu.Unlock()
				}
			} else if tenure != nil {
				summary := v.runtime.summary()
				v.mu.Lock()
				stalled := v.observation.health.Stalled
				v.mu.Unlock()
				summary.Ready = summary.Ready && !stalled
				if err := tenure.Renew(c.ctx, summary); err != nil {
					runCancel()
					var runErr error
					if runDone != nil {
						runErr = <-runDone
						runDone = nil
					}
					terminal = v.writerFailure(runErr)
					c.stopMu.Lock()
					v.mu.Lock()
					v.terminal = terminal
					if stopRequested(c.stop) || v.runtime.isDraining() {
						select {
						case <-v.runtime.drained:
						default:
							v.terminal = preferProcessingFailure(err, runErr)
						}
					}
					v.tenure = nil
					v.mu.Unlock()
					c.stopMu.Unlock()
					tenure = nil
					c.emit(Event{Kind: "lease_lost", ViewName: v.writer.config.ViewName, Outcome: string(errorCode(err))})
				}
			}
			if err := v.observe(c.ctx, c.id); err != nil {
				code := errorCode(err)
				if code == StateMismatch || code == ConfigMismatch {
					v.writer.mu.Lock()
					v.writer.rejectIncompatible(c.ctx, err)
					v.writer.mu.Unlock()
					terminal = setupError(BrokenView, "view observation found incompatible state", err)
					v.mu.Lock()
					v.terminal = terminal
					v.observation.validUntil = time.Time{}
					v.mu.Unlock()
					c.emit(Event{Kind: "state_failure", ViewName: v.writer.config.ViewName, Outcome: string(code)})
				}
			}
			timer.Reset(max(time.Millisecond, interval-time.Since(tickStarted)))
		}
	}
}

func (c *engineCycle) shutdown(ctx context.Context, o StopOptions) error {
	timeout := time.Duration(0)
	for _, v := range c.views {
		timeout = max(timeout, v.writer.store.timeout)
	}
	deadline := time.Now().Add(o.Timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	var flushErr error
	if !o.Force {
		drainCtx, cancel := context.WithDeadline(ctx, deadline)
		for _, v := range c.views {
			v.runtime.beginDrain()
		}
		ticker := time.NewTicker(time.Millisecond * 5)
	waitDrain:
		for {
			all := true
			for _, v := range c.views {
				v.mu.Lock()
				t := v.tenure
				terminal := v.terminal
				v.mu.Unlock()
				if terminal != nil {
					flushErr = terminal
					break waitDrain
				}
				if t != nil {
					select {
					case <-v.runtime.drained:
					default:
						all = false
					}
				}
			}
			if all {
				break
			}
			select {
			case <-drainCtx.Done():
				flushErr = drainCtx.Err()
				break waitDrain
			case <-ticker.C:
			}
		}
		ticker.Stop()
		cancel()
	}
	// All cursor/session close attempts and lease releases share this allowance.
	cleanupDeadline := time.Now().Add(2 * timeout)
	for _, v := range c.views {
		v.runtime.mu.Lock()
		v.runtime.cleanupDeadline = cleanupDeadline
		v.runtime.mu.Unlock()
	}
	c.cancel()
	var workers sync.WaitGroup
	var mu sync.Mutex
	var cleanupErrors []error
	for _, v := range c.views {
		workers.Add(1)
		go func(v *engineView) {
			defer workers.Done()
			<-v.done
			v.mu.Lock()
			t := v.tenure
			v.mu.Unlock()
			var err error
			if t != nil {
				releaseCtx, cancel := context.WithDeadline(context.Background(), cleanupDeadline)
				err = t.Release(releaseCtx)
				cancel()
			}
			v.runtime.mu.Lock()
			errs := append([]error(nil), v.runtime.cleanupErrors...)
			v.runtime.mu.Unlock()
			if err != nil {
				var public *Error
				if !errors.As(err, &public) || public.Code != LeaseLost || public.Cause != nil {
					errs = append(errs, err)
				}
			}
			mu.Lock()
			cleanupErrors = append(cleanupErrors, errs...)
			mu.Unlock()
		}(v)
	}
	workers.Wait()
	<-c.observerDone
	var result error
	if flushErr != nil {
		result = setupError(ShutdownFlushFailed, "accepted work did not drain", errors.Join(append([]error{flushErr}, cleanupErrors...)...))
	} else if len(cleanupErrors) > 0 {
		result = setupError(ShutdownCleanupFailed, "owned resource cleanup failed", errors.Join(cleanupErrors...))
	}
	// The observer is caller-guaranteed nonblocking; deliver the final event here
	// after the dispatcher joined, outside all correctness locks.
	if c.observer != nil {
		func() {
			defer func() { _ = recover() }()
			c.observer.TryEmit(Event{Kind: "shutdown", Outcome: string(errorCode(result))})
		}()
	}
	return result
}

func launchTenure(parent context.Context, t *Tenure) (chan error, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan error, 1)
	go func() { defer cancel(); done <- t.Run(ctx) }()
	return done, cancel
}

// Writer is the single source of sticky safety classification. Engine must not
// maintain a second, inevitably divergent list of public safety codes.
func (v *engineView) writerFailure(cause error) error {
	v.writer.mu.Lock()
	broken := v.writer.brokenCause
	v.writer.mu.Unlock()
	if broken == nil && errorCode(cause) == BrokenView {
		broken = cause
	}
	if broken != nil {
		return setupError(BrokenView, "view requires operator repair", broken)
	}
	return nil
}

func stopRequested(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}
