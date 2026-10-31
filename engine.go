package mdbmv

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	AlreadyStarted        ErrorCode = "AlreadyStarted"
	UnknownView           ErrorCode = "UnknownView"
	ShuttingDown          ErrorCode = "ShuttingDown"
	ShutdownFlushFailed   ErrorCode = "ShutdownFlushFailed"
	ShutdownCleanupFailed ErrorCode = "ShutdownCleanupFailed"
)

// StopOptions selects a drain deadline. Nil uses a normal 30 second drain.
// A non-nil options value permits zero Timeout for an immediate deadline.
type StopOptions struct {
	Force   bool
	Timeout time.Duration
}

// Engine owns lifecycle tasks, and borrows the database/client passed to Start.
// Its zero value is stopped and ready for use. Do not copy an Engine after use.
type Engine struct {
	mu         sync.Mutex
	state      string
	transition *engineTransition
	cycle      *engineCycle
	lastStop   ErrorCode
}
type engineTransition struct {
	done chan struct{}
	err  error
}
type engineCycle struct {
	id           string
	ctx          context.Context
	cancel       context.CancelFunc
	stop         chan struct{}
	views        []*engineView
	observer     Observer
	events       chan Event
	observerDone chan struct{}
}
type engineView struct {
	writer      *Writer
	identity    setupView
	runtime     *runtimeView
	refresh     chan struct{}
	done        chan struct{}
	mu          sync.Mutex
	tenure      *Tenure
	observation viewObservation
	terminal    error
}

// Start validates and sets up all views before launching background tasks.
// ctx bounds startup only; Stop owns the launched tasks' lifetime.
func (e *Engine) Start(ctx context.Context, database *mongo.Database, configs []Config, observer Observer) error {
	for {
		e.mu.Lock()
		switch e.state {
		case "starting":
			tr := e.transition
			e.mu.Unlock()
			select {
			case <-tr.done:
				if tr.err != nil {
					return tr.err
				}
				return setupError(AlreadyStarted, "concurrent start completed", nil)
			case <-ctx.Done():
				return ctx.Err()
			}
		case "running":
			e.mu.Unlock()
			return setupError(AlreadyStarted, "engine is running", nil)
		case "stopping":
			tr := e.transition
			e.mu.Unlock()
			select {
			case <-tr.done:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		default:
			tr := &engineTransition{done: make(chan struct{})}
			e.transition = tr
			e.state = "starting"
			id := bson.NewObjectID().Hex()
			e.cycle = &engineCycle{id: id}
			e.mu.Unlock()
			cycle, err := prepareCycle(ctx, database, configs, observer, id)
			e.mu.Lock()
			if err != nil {
				e.state = "stopped"
			} else {
				e.cycle = cycle
				e.lastStop = ""
				e.state = "running"
				cycle.launch()
			}
			tr.err = err
			close(tr.done)
			e.mu.Unlock()
			return err
		}
	}
}

func prepareCycle(ctx context.Context, db *mongo.Database, configs []Config, observer Observer, id string) (*engineCycle, error) {
	normalized, err := NormalizeConfigs(configs)
	if err != nil {
		return nil, err
	}
	if db == nil {
		return nil, invalid("database is required")
	}
	// Copy inputs through the normalized representation, including resolved options.
	copied := make([]Config, len(normalized))
	for i, n := range normalized {
		copied[i] = configFromNormalized(n)
	}
	if err = Setup(ctx, db, copied); err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	c := &engineCycle{id: id, ctx: runCtx, cancel: cancel, stop: make(chan struct{}), observer: observer, events: make(chan Event, 128), observerDone: make(chan struct{})}
	for _, config := range copied {
		w, err := NewWriter(db, config)
		if err != nil {
			cancel()
			return nil, err
		}
		identity, err := w.preflight(ctx)
		if err != nil {
			cancel()
			return nil, err
		}
		r := newRuntimeView(w.config, c.emit)
		w.store.closeContext = func() (context.Context, context.CancelFunc) { return r.cleanupContext(w.store.timeout) }
		w.store.recordCleanup = r.cleanupError
		c.views = append(c.views, &engineView{writer: w, identity: identity, runtime: r, refresh: make(chan struct{}, 1), done: make(chan struct{})})
	}
	return c, nil
}

// Stop shares the first caller's shutdown options and result among concurrent
// callers. ctx cancellation shortens the drain; cleanup still joins owned tasks.
func (e *Engine) Stop(ctx context.Context, options *StopOptions) error {
	o := StopOptions{Timeout: 30 * time.Second}
	if options != nil {
		o = *options
	}
	if o.Timeout < 0 {
		return invalid("shutdown timeout must be nonnegative")
	}
	for {
		e.mu.Lock()
		switch e.state {
		case "starting":
			tr := e.transition
			e.mu.Unlock()
			<-tr.done
			continue
		case "stopping":
			tr := e.transition
			e.mu.Unlock()
			<-tr.done
			return tr.err
		case "running":
			tr := &engineTransition{done: make(chan struct{})}
			e.transition = tr
			e.state = "stopping"
			c := e.cycle
			close(c.stop)
			c.emit(Event{Kind: "lifecycle", Outcome: "stopping"})
			e.mu.Unlock()
			err := c.shutdown(ctx, o)
			e.mu.Lock()
			e.state = "stopped"
			e.lastStop = errorCode(err)
			tr.err = err
			close(tr.done)
			e.mu.Unlock()
			return err
		default:
			e.mu.Unlock()
			return nil
		}
	}
}

// RefreshFullView serializes per-view requests. Admission is rechecked after
// waiting, in shutdown/name/broken/leadership order.
func (e *Engine) RefreshFullView(ctx context.Context, name string) error {
	e.mu.Lock()
	if e.state == "stopping" {
		e.mu.Unlock()
		return setupError(ShuttingDown, "engine is stopping", nil)
	}
	c := e.cycle
	var v *engineView
	if c != nil {
		for _, candidate := range c.views {
			if candidate.writer.config.ViewName == name {
				v = candidate
				break
			}
		}
	}
	if v == nil {
		e.mu.Unlock()
		return setupError(UnknownView, "view is not configured", nil)
	}
	running := e.state == "running"
	e.mu.Unlock()
	if !running {
		return setupError(NotLeader, "engine is stopped", nil)
	}
	select {
	case v.refresh <- struct{}{}:
	case <-c.stop:
		return setupError(ShuttingDown, "engine is stopping", nil)
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-v.refresh }()
	select {
	case <-c.stop:
		return setupError(ShuttingDown, "engine is stopping", nil)
	default:
	}
	v.mu.Lock()
	t := v.tenure
	terminal := v.terminal
	v.mu.Unlock()
	if errorCode(terminal) == BrokenView {
		return terminal
	}
	if t == nil {
		return setupError(NotLeader, "view has no local tenure", nil)
	}
	t.writer.mu.Lock()
	broken := t.writer.brokenCause
	lost := t.lost
	t.writer.mu.Unlock()
	select {
	case <-c.stop:
		return setupError(ShuttingDown, "engine is stopping", nil)
	default:
	}
	if broken != nil {
		return setupError(BrokenView, "view requires operator repair", broken)
	}
	if lost {
		return setupError(NotLeader, "local tenure lost authority", nil)
	}
	err := t.Refresh(ctx)
	if err != nil && errorCode(err) != RefreshFailed {
		return setupError(RefreshFailed, "admitted refresh failed", err)
	}
	return err
}

func errorCode(err error) ErrorCode {
	var public *Error
	if errors.As(err, &public) {
		return public.Code
	}
	return ""
}
