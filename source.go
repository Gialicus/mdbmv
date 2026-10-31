package mdbmv

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// RunSource processes source notifications for this tenure. A complete baseline
// and initialized durable position are required; the caller owns lease renewal.
// It borrows the client and returns after its reader and cursor have stopped.
// Canceling does not drain volatile work: it remains covered by durable replay.
func (t *Tenure) RunSource(ctx context.Context) error { return t.runStreams(ctx, false) }

func (t *Tenure) runSource(ctx context.Context, opened chan<- struct{}) error {
	var err error
	for {
		err = t.retrySource(ctx, func() error {
			state, e := t.loadSourcePosition(ctx)
			if e != nil {
				return e
			}
			return t.sourceEpoch(ctx, state, opened)
		}, &t.sourceRun)
		if !errors.Is(err, errSourceReopen) {
			return err
		}
	}
}

func (t *Tenure) runStreams(ctx context.Context, lookups bool) error {
	w := t.writer
	w.mu.Lock()
	if t.sourceRunning {
		w.mu.Unlock()
		return setupError(SourceAlreadyRunning, "source is already running for this tenure", nil)
	}
	runCtx, cancel := context.WithCancel(ctx)
	t.sourceRunning = true
	t.sourceCancel = cancel
	w.mu.Unlock()
	defer func() { cancel(); w.mu.Lock(); t.sourceRunning = false; t.sourceCancel = nil; w.mu.Unlock() }()
	var err error
	if lookups {
		err = t.runAllStreams(runCtx)
	} else {
		err = t.runSource(runCtx, nil)
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	// A terminal callback from a retired tenure cannot publish through the
	// writer's newly acquired authority. A failure already recorded by preflight
	// retains its specific public error even though that recording revoked t.
	if w.current != t || t.lost && w.brokenCause == nil {
		return t.lostError()
	}
	if !t.lost {
		w.rejectIncompatible(ctx, err)
	}
	if errors.Is(err, context.Canceled) && t.lost {
		return t.lostError()
	}
	return err
}

// Each invocation owns fresh buffers and one reader. Explicit reopen waits for
// the old reader to finish before abandoning its epoch and reading durable state.
func (t *Tenure) sourceEpoch(parent context.Context, state sourcePosition, opened chan<- struct{}) error {
	w := t.writer
	o := w.config.Options
	opts := options.ChangeStream().SetBatchSize(int32(o.StreamBatchSize)).SetCollation(*binaryCollation()).SetMaxAwaitTime(min(250*time.Millisecond, w.store.timeout/2))
	switch state.position.Lookup("kind").StringValue() {
	case "resumeAfter":
		opts.SetResumeAfter(state.position.Lookup("value").Document())
	case "operationTime":
		sec, inc := state.position.Lookup("value").Timestamp()
		ts := bson.Timestamp{T: sec, I: inc}
		opts.SetStartAtOperationTime(&ts)
	default:
		return setupError(RefreshRequired, "source position is uninitialized", nil)
	}
	openCtx, cancelOpen := context.WithTimeout(parent, w.store.timeout)
	stream, err := w.store.db.Collection(w.config.Source.Collection).Watch(openCtx, mongo.Pipeline{}, opts)
	cancelOpen()
	if err != nil {
		return classifySourceError(err)
	}
	if opened != nil {
		select {
		case opened <- struct{}{}:
		default:
		}
	}
	ctx, cancel := context.WithCancel(parent)
	b := newSourceBuffer(int(o.MaxBufferSize))
	readDone := make(chan error, 1)
	go func() { err := t.readSource(ctx, stream, b); readDone <- err; cancel() }()
	err = t.flushSource(ctx, b, state)
	cancel()
	readErr := <-readDone
	cleanup, done := context.WithTimeout(context.Background(), w.store.timeout)
	closeErr := stream.Close(cleanup)
	done()
	if readErr != nil && !errors.Is(readErr, context.Canceled) && !errors.Is(readErr, context.DeadlineExceeded) {
		return readErr
	}
	if err != nil {
		return err
	}
	return closeErr
}
func (t *Tenure) readSource(ctx context.Context, stream *mongo.ChangeStream, b *sourceBuffer) error {
	for ctx.Err() == nil {
		bounded, cancel := context.WithTimeout(ctx, t.writer.store.timeout)
		next := stream.TryNext(bounded)
		cancel()
		if !next {
			if err := stream.Err(); err != nil {
				return classifySourceError(err)
			}
			if stream.ID() == 0 {
				return setupError(ObservedNamespaceChanged, "source cursor closed", nil)
			}
			continue
		}
		id, token, required, err := parseSourceEvent(stream.Current)
		if err != nil {
			return err
		}
		if err := b.publish(ctx, id, token, required); err != nil {
			return err
		}
		// Only ID/token/time survive publication, not full raw events. Remaining
		// prefetched events plus the handler never exceed StreamBatchSize.
		stream.Current = nil
	}
	return ctx.Err()
}
func (t *Tenure) flushSource(ctx context.Context, b *sourceBuffer, state sourcePosition) error {
	o := t.writer.config.Options
	for {
		snapshot, err := b.take(ctx, t.sourceRun.completed, o)
		if err != nil {
			return err
		}
		batch := int(min(o.FlushTransactionBatchSize, o.MaxBufferSize))
		for start := 0; start < len(snapshot.ids); start += batch {
			ids := snapshot.ids[start:min(len(snapshot.ids), start+batch)]
			if err = t.retrySource(ctx, func() error { return t.applySourceBatch(ctx, ids, snapshot.required, state) }, nil); err != nil {
				return err
			}
		}
		commitID := bson.NewObjectID().Hex()
		if err = t.retrySource(ctx, func() error { return t.checkpointSource(ctx, state, snapshot.token, commitID) }, nil); err != nil {
			return err
		}
		state.revision++
		t.sourceRun.completed = time.Now()
		t.sourceRun.checkpoints++
		b.acknowledge()
	}
}

type sourceRun struct {
	completed   time.Time
	checkpoints uint64
}

func (t *Tenure) retrySource(ctx context.Context, fn func() error, progress *sourceRun) error {
	o := t.writer.config.Options
	for attempt := int64(0); ; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var before uint64
		if progress != nil {
			before = progress.checkpoints
		}
		err := classifySourceError(fn())
		if progress != nil && progress.checkpoints != before {
			attempt = 0
		}
		if err == nil {
			return nil
		}
		var public *Error
		if errors.As(err, &public) && public.Code != SetupFailed {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, errSourceReopen) {
			return err
		}
		if errors.Is(err, errGuardExhausted) {
			w := t.writer
			w.mu.Lock()
			e := t.updateLease(ctx, true, counterBrokenUpdate())
			t.revoke()
			w.mu.Unlock()
			if e != nil {
				return e
			}
			return setupError(BrokenView, "CounterExhausted", nil)
		}
		if (attempt+1)%o.FlushAttemptLimit == 0 {
			timer := time.NewTimer(time.Duration(o.RetryMaxMs) * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			attempt = -1
		} else if err = writerBackoff(ctx, o, attempt); err != nil {
			return err
		}
	}
}

// Labels win over codes. Unknown failures remain infrastructure; a singleton
// data failure stays uncheckpointed until ticket 07 adds document isolation.
func classifySourceError(err error) error {
	if err == nil {
		return nil
	}
	if hasLabel(err, "TransientTransactionError") || hasLabel(err, "UnknownTransactionCommitResult") {
		return err
	}
	var server mongo.ServerError
	if !errors.As(err, &server) {
		return err
	}
	for _, code := range []int{286} {
		if server.HasErrorCode(code) {
			return setupError(RefreshRequired, "source history is unavailable", err)
		}
	}
	for _, code := range []int{13, 18, 2, 9, 20, 72, 73, 115, 260, 280} {
		if server.HasErrorCode(code) {
			return setupError(StateMismatch, "source operation is unsupported or unauthorized", err)
		}
	}
	if server.HasErrorCode(26) {
		return setupError(ObservedNamespaceChanged, "source namespace is missing", err)
	}
	return err
}

func parseSourceEvent(raw bson.Raw) (bson.RawValue, bson.Raw, bson.Timestamp, error) {
	fail := func(code ErrorCode, message string) (bson.RawValue, bson.Raw, bson.Timestamp, error) {
		return bson.RawValue{}, nil, bson.Timestamp{}, setupError(code, message, nil)
	}
	op, ok := raw.Lookup("operationType").StringValueOK()
	if !ok {
		return fail(MalformedChangeEvent, "missing operation type")
	}
	switch op {
	case "insert", "update", "replace", "delete":
	case "drop", "rename", "dropDatabase", "invalidate":
		return fail(ObservedNamespaceChanged, "observed source namespace changed")
	default:
		return fail(UnsupportedChangeEvent, "unsupported source event")
	}
	id := raw.Lookup("documentKey", "_id")
	sec, inc, ok := raw.Lookup("clusterTime").TimestampOK()
	token, tokenOK := raw.Lookup("_id").DocumentOK()
	if !ok || !tokenOK || id.Type == 0 || id.Validate() != nil {
		return fail(MalformedChangeEvent, "source mutation lacks identity, position or causal time")
	}
	return id, token, bson.Timestamp{T: sec, I: inc}, nil
}
