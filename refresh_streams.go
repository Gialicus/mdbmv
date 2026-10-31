package mdbmv

import (
	"context"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// The reader stages at most one event and waits for its durable acknowledgment.
// Batch size one makes driver-prefetch + handler + staging a single raw slot,
// including maxInFlightEvents=1. io serializes cursor polling with intake freeze;
// no capacity wait holds it, and materialization never holds it.
type stagedStream struct {
	io         sync.Mutex
	cursor     *mongo.ChangeStream
	state      streamPosition
	events     chan *stagedEvent
	paused     bool
	resume     chan struct{}
	intakeDone chan struct{}
	progress   *sourceRun
}
type stagedEvent struct {
	id       bson.RawValue
	token    bson.Raw
	required bson.Timestamp
	accepted time.Time
	done     chan struct{}
}

func (t *Tenure) viewEpoch(parent context.Context, refresh bool, completed chan<- error) (result error) {
	ctx, cancel := context.WithCancel(parent)
	var workers sync.WaitGroup
	var readers sync.WaitGroup
	var streams []*stagedStream
	var failureMu sync.Mutex
	var failure error
	fail := func(err error) {
		failureMu.Lock()
		failure = preferProcessingFailure(failure, err)
		failureMu.Unlock()
		cancel()
	}
	defer func() {
		cancel()
		workers.Wait()
		for _, s := range streams {
			cleanup, done := t.cleanupContext()
			t.cleanupError(s.cursor.Close(cleanup))
			t.streamRuntime(s.state.collection, func(r *runtimeStream) {
				r.open = false
				r.pending = 0
				r.inFlight = 0
				r.fanout = false
				r.runnable = false
			})
			done()
		}
		failureMu.Lock()
		result = preferProcessingFailure(result, failure)
		failureMu.Unlock()
	}()
	required, err := t.refreshRequired(ctx)
	if err != nil {
		return err
	}
	refresh = refresh || required
	if t.runtime != nil {
		t.runtime.mu.Lock()
		t.runtime.refreshing = refresh
		t.runtime.mu.Unlock()
	}
	var generation int64
	if refresh {
		var boundary bson.Timestamp
		var err error
		generation, boundary, err = t.prepareRefresh(ctx)
		if err != nil {
			return err
		}
		if err = t.persistBoundary(ctx, generation, boundary); err != nil {
			return err
		}
	}
	for _, name := range observedCollections(t.writer.config) {
		state, err := t.epochPosition(ctx, name, generation)
		if err != nil {
			return err
		}
		cursor, err := t.openStreamBatch(ctx, state, 1)
		if err != nil {
			return err
		}
		progress := &t.sourceRun
		if name != t.writer.config.Source.Collection {
			if t.lookupRuns == nil {
				t.lookupRuns = make(map[string]*sourceRun)
			}
			progress = t.lookupRuns[name]
			if progress == nil {
				progress = &sourceRun{}
				t.lookupRuns[name] = progress
			}
		}
		s := &stagedStream{cursor: cursor, state: state, events: make(chan *stagedEvent, 1), progress: progress, intakeDone: make(chan struct{})}
		streams = append(streams, s)
		t.streamRuntime(name, func(r *runtimeStream) { r.open = true; r.generation = state.generation })
		t.runtimeEvent("stream_reopen", name, "", 0)
		workers.Add(1)
		readers.Add(1)
		go func() {
			defer workers.Done()
			defer readers.Done()
			defer close(s.intakeDone)
			if err := t.stageEvents(ctx, s); err != nil {
				fail(err)
			}
		}()
	}
	if refresh {
		w := t.writer
		w.mu.Lock()
		boundary := w.causal
		w.mu.Unlock()
		if err := t.scanRefresh(ctx, generation, boundary, w.config.Source.Collection, "scanning"); err != nil {
			return err
		}
		if err := t.refreshTransaction(ctx, generation, "scanning", func(ctx context.Context) error { return t.setRefreshPhase(ctx, "reconciling", nil) }); err != nil {
			return err
		}
		if err := t.scanRefresh(ctx, generation, boundary, w.config.ViewName, "reconciling"); err != nil {
			return err
		}
		// A failed ID can disappear without ever having had output, so neither
		// source nor output enumeration alone can reconcile every old episode.
		if err := t.scanRefresh(ctx, generation, boundary, deadLettersCollection, "reconciling"); err != nil {
			return err
		}
		if err := t.refreshTransaction(ctx, generation, "reconciling", func(ctx context.Context) error { return t.setRefreshPhase(ctx, "catchingUp", nil) }); err != nil {
			return err
		}
		// Freeze each reader, including any poll in flight. A staged event is the
		// finite local cut; driver events not yet delivered remain normal backlog.
		for _, s := range streams {
			s.io.Lock()
			s.paused = true
			s.resume = make(chan struct{})
			s.io.Unlock()
		}
		for _, s := range streams {
			select {
			case event := <-s.events:
				if err := t.applyStaged(ctx, s, event, true); err != nil {
					return err
				}
			default:
			}
		}
		if err := t.refreshTransaction(ctx, generation, "catchingUp", func(ctx context.Context) error { return t.setRefreshPhase(ctx, "none", nil) }); err != nil {
			return err
		}
		for _, s := range streams {
			s.io.Lock()
			s.paused = false
			close(s.resume)
			s.io.Unlock()
		}
	}
	if t.runtime != nil {
		t.runtime.mu.Lock()
		t.runtime.refreshing = false
		t.runtime.mu.Unlock()
	}
	if completed != nil {
		completed <- nil
	}
	for _, s := range streams {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				select {
				case event := <-s.events:
					if err := t.applyStaged(ctx, s, event, false); err != nil {
						fail(err)
						return
					}
				case <-s.intakeDone:
					// Intake has stopped; only accepted events are drain work.
					select {
					case event := <-s.events:
						if err := t.applyStaged(ctx, s, event, false); err != nil {
							fail(err)
						}
					default:
					}
					return
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.drainSignal():
		readers.Wait()
		workers.Wait()
		return errViewDrained
	}
}

func (t *Tenure) epochPosition(ctx context.Context, name string, generation int64) (streamPosition, error) {
	w := t.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := t.sourceAuthority(); err != nil {
		return streamPosition{}, err
	}
	bounded, cancel := context.WithTimeout(ctx, w.store.timeout)
	defer cancel()
	r, err := t.writer.readStreamResume(bounded, name)
	if err != nil {
		return streamPosition{}, err
	}
	return streamPosition{collection: name, generation: r.Lookup("resumeGeneration").Int64(), revision: r.Lookup("revision").Int64(), position: append(bson.Raw(nil), r.Lookup("position").Document()...), refreshGeneration: generation}, nil
}

func (t *Tenure) stageEvents(ctx context.Context, s *stagedStream) error {
	for ctx.Err() == nil {
		if t.intakeStopped() {
			return nil
		}
		s.io.Lock()
		if t.intakeStopped() {
			s.io.Unlock()
			return nil
		}
		if s.paused {
			resume := s.resume
			s.io.Unlock()
			select {
			case <-resume:
				continue
			case <-t.drainSignal():
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		bounded, cancel := context.WithTimeout(ctx, t.writer.store.timeout)
		next := s.cursor.TryNext(bounded)
		cancel()
		if !next {
			err := s.cursor.Err()
			closed := s.cursor.ID() == 0
			s.io.Unlock()
			if err != nil {
				return err
			}
			if closed {
				return setupError(ObservedNamespaceChanged, "refresh stream closed", nil)
			}
			continue
		}
		if t.intakeStopped() {
			s.cursor.Current = nil
			s.io.Unlock()
			return nil
		}
		id, token, required, err := parseSourceEvent(s.cursor.Current)
		if err != nil {
			s.io.Unlock()
			return err
		}
		id.Value = append([]byte(nil), id.Value...)
		event := &stagedEvent{id: id, token: append(bson.Raw(nil), token...), required: required, accepted: time.Now(), done: make(chan struct{})}
		s.cursor.Current = nil
		t.streamRuntime(s.state.collection, func(r *runtimeStream) {
			r.inFlight = 1
			if s.state.collection == t.writer.config.Source.Collection {
				r.pending = 1
			}
		})
		s.events <- event
		s.io.Unlock()
		select {
		case <-event.done:
		case <-t.drainSignal():
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return ctx.Err()
}
func (t *Tenure) applyStaged(ctx context.Context, s *stagedStream, event *stagedEvent, catchup bool) error {
	if !catchup {
		timer := time.NewTimer(time.Until(sourceEligible(event.accepted, event.accepted, s.progress.completed, t.writer.config.Options)))
		select {
		case <-timer.C:
		case <-t.drainSignal():
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
	t.streamRuntime(s.state.collection, func(r *runtimeStream) {
		if s.state.collection == t.writer.config.Source.Collection {
			r.pending = 1
		}
		r.runnable = true
		r.fanout = s.state.collection != t.writer.config.Source.Collection
	})
	retry := func(work func() error) error {
		// Catch-up belongs to the bounded refresh attempt; the outer coordinator
		// restarts the whole protocol on failure. Ordinary intake retains its event.
		if catchup {
			return classifySourceError(work())
		}
		return t.retrySource(ctx, work, nil)
	}
	work := t.streamWork([]bson.RawValue{event.id}, s.state)
	err := retry(func() error {
		if s.state.collection == t.writer.config.Source.Collection {
			return t.applyStreamWork(ctx, work, event.required)
		}
		return t.enumerateLookup(ctx, s.state, event.id, event.required, catchup)
	})
	if err != nil {
		return err
	}
	commitID := bson.NewObjectID().Hex()
	if err = retry(func() error { return t.checkpointStream(ctx, s.state, event.token, commitID) }); err != nil {
		return err
	}
	s.state.revision++
	s.progress.completed = time.Now()
	s.progress.checkpoints++
	t.streamRuntime(s.state.collection, func(r *runtimeStream) { r.inFlight = 0; r.pending = 0; r.fanout = false; r.runnable = false })
	s.io.Lock()
	close(event.done)
	s.io.Unlock()
	return nil
}
