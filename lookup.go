package mdbmv

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// RunStreams processes source and distinct lookup streams for this tenure.
// It requires a completed baseline; callers own lease renewal and refresh.
// Cancellation joins all workers; uncheckpointed events replay on restart.
// RunSource and RunStreams are mutually exclusive on the same tenure.
func (t *Tenure) RunStreams(ctx context.Context) error { return t.runStreams(ctx, true) }

func (t *Tenure) runAllStreams(parent context.Context) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	names := observedCollections(t.writer.config)
	if t.lookupRuns == nil {
		t.lookupRuns = make(map[string]*sourceRun)
	}
	results := make(chan error, len(names))
	opened := make(chan struct{}, 1)
	go func() { results <- t.runSource(ctx, opened) }()
	started := 1
	waitOpen := func(opened <-chan struct{}) error {
		select {
		case <-opened:
			return nil
		case err := <-results:
			cancel()
			for i := 1; i < started; i++ {
				<-results
			}
			return err
		}
	}
	if err := waitOpen(opened); err != nil {
		return err
	}
	for _, name := range names[1:] {
		started++
		lookupOpened := make(chan struct{}, 1)
		progress := t.lookupRuns[name]
		if progress == nil {
			progress = &sourceRun{}
			t.lookupRuns[name] = progress
		}
		go func(name string, progress *sourceRun) {
			var err error
			for {
				err = t.retrySource(ctx, func() error {
					state, e := t.loadStreamPosition(ctx, name)
					if e != nil {
						return e
					}
					return t.lookupEpoch(ctx, state, progress, lookupOpened)
				}, progress)
				if !errors.Is(err, errSourceReopen) {
					break
				}
			}
			results <- err
		}(name, progress)
		if err := waitOpen(lookupOpened); err != nil {
			return err
		}
	}
	var first error
	for range names {
		err := <-results
		first = preferProcessingFailure(first, err)
		cancel()
	}
	return first
}

func (t *Tenure) lookupEpoch(ctx context.Context, state streamPosition, progress *sourceRun, opened chan<- struct{}) error {
	w := t.writer
	o := w.config.Options
	stream, err := t.openStream(ctx, state)
	if err != nil {
		return err
	}
	select {
	case opened <- struct{}{}:
	default:
	}
	defer func() {
		cleanup, done := t.cleanupContext()
		defer done()
		stream.Close(cleanup)
	}()
	for ctx.Err() == nil {
		bounded, cancel := context.WithTimeout(ctx, w.store.timeout)
		next := stream.TryNext(bounded)
		cancel()
		if !next {
			if err = stream.Err(); err != nil {
				return err
			}
			if stream.ID() == 0 {
				return setupError(ObservedNamespaceChanged, "lookup cursor closed", nil)
			}
			continue
		}
		id, token, required, e := parseSourceEvent(stream.Current)
		stream.Current = nil
		if e != nil {
			return e
		}
		accepted := time.Now()
		timer := time.NewTimer(time.Until(sourceEligible(accepted, accepted, progress.completed, o)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		// An interrupted enumeration restarts from the beginning, keeping this event
		// and its token uncommitted. Each completed block is independently replayable.
		if err = t.retrySource(ctx, func() error { return t.enumerateLookup(ctx, state, id, required, false) }, nil); err != nil {
			return err
		}
		commitID := bson.NewObjectID().Hex()
		if err = t.retrySource(ctx, func() error { return t.checkpointStream(ctx, state, token, commitID) }, nil); err != nil {
			return err
		}
		state.revision++
		progress.completed = time.Now()
		progress.checkpoints++
	}
	return ctx.Err()
}

func (t *Tenure) enumerateLookup(ctx context.Context, state streamPosition, id bson.RawValue, required bson.Timestamp, finite bool) error {
	if id.Type == bson.TypeNull {
		return nil
	}
	w := t.writer
	var relations bson.A
	for _, lookup := range w.config.Lookups {
		if lookup.Collection == state.collection {
			relations = append(relations, bson.D{{Key: lookup.LocalField, Value: bson.D{{Key: "$eq", Value: id}}}})
		}
	}
	filter := bson.D{{Key: "$or", Value: relations}}
	w.mu.Lock()
	if err := t.sourceAuthority(); err != nil {
		w.mu.Unlock()
		return err
	}
	w.causal = laterTimestamp(w.causal, required)
	session, err := w.session()
	w.mu.Unlock()
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := t.cleanupContext()
		defer cancel()
		session.EndSession(cleanup)
	}()
	sc := mongo.NewSessionContext(ctx, session)
	bounded, cancel := context.WithTimeout(sc, w.store.timeout)
	// The cursor holds at most MaxBufferSize IDs. Consume/apply one at a time,
	// retaining no global visited set and never fetching ahead of applied work.
	cursor, err := w.store.db.Collection(w.config.Source.Collection).Find(bounded, filter, options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}).SetCollation(binaryCollation()).SetBatchSize(int32(w.config.Options.MaxBufferSize)))
	cancel()
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := t.cleanupContext()
		defer cancel()
		t.cleanupError(cursor.Close(cleanup))
	}()
	t.streamRuntime(state.collection, func(r *runtimeStream) { r.pending = cursor.RemainingBatchLength() })
	for {
		bounded, cancel = context.WithTimeout(sc, w.store.timeout)
		next := cursor.Next(bounded)
		cancel()
		if !next {
			if cursor.Err() == nil {
				t.runtimeEvent("fanout_completed", state.collection, "", 0)
			}
			return cursor.Err()
		}
		t.streamRuntime(state.collection, func(r *runtimeStream) { r.pending = 1 + cursor.RemainingBatchLength() })
		id := cursor.Current.Lookup("_id")
		if id.Type == 0 {
			return setupError(StateMismatch, "fan-out source ID missing", nil)
		}
		work := t.streamWork([]bson.RawValue{id}, state)
		apply := func() error { return t.applyStreamWork(ctx, work, required) }
		err = apply()
		// Finish an isolated singleton before abandoning its cursor. Other
		// infrastructure failures restart enumeration immediately, as §9.3
		// requires. A completed local retry still restarts the whole event.
		if err != nil && !finite && len(work.pending) > 0 {
			interrupted := err
			if retryErr := t.retrySource(ctx, apply, nil); retryErr != nil {
				return retryErr
			}
			return interrupted
		}
		if err != nil {
			return err
		}
		t.streamRuntime(state.collection, func(r *runtimeStream) { r.pending = cursor.RemainingBatchLength() })
		t.runtimeEvent("fanout_block", state.collection, "fanout_ids_total", 1)
	}
}

// openStream keeps source and lookup resume options identical.
func (t *Tenure) openStream(ctx context.Context, state streamPosition) (*mongo.ChangeStream, error) {
	return t.openStreamBatch(ctx, state, int32(t.writer.config.Options.StreamBatchSize))
}

func (t *Tenure) openStreamBatch(ctx context.Context, state streamPosition, batch int32) (*mongo.ChangeStream, error) {
	w := t.writer
	opts := options.ChangeStream().SetBatchSize(batch).SetCollation(*binaryCollation()).SetMaxAwaitTime(min(250*time.Millisecond, w.store.timeout/2))
	switch state.position.Lookup("kind").StringValue() {
	case "resumeAfter":
		opts.SetResumeAfter(state.position.Lookup("value").Document())
	case "operationTime":
		sec, inc := state.position.Lookup("value").Timestamp()
		ts := bson.Timestamp{T: sec, I: inc}
		opts.SetStartAtOperationTime(&ts)
	default:
		return nil, setupError(RefreshRequired, "stream position is uninitialized", nil)
	}
	bounded, cancel := context.WithTimeout(ctx, w.store.timeout)
	defer cancel()
	return w.store.db.Collection(t.positionCollection(state)).Watch(bounded, mongo.Pipeline{}, opts)
}
