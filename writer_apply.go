package mdbmv

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Apply recomputes a bounded batch from current source state in one fenced
// transaction, splitting further when server limits require it. IDs retain their BSON type/body; numeric matching is MongoDB's.
// required is an event's clusterTime, or zero when there is no event bound.
// It neither checkpoints nor admits incremental work during a refresh: its
// caller must own the lifecycle's current phase/epoch reservation.
func (t *Tenure) Apply(ctx context.Context, ids []bson.RawValue, required bson.Timestamp) error {
	w := t.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	if t.lost {
		return t.lostError()
	}
	limit := min(w.config.Options.FlushTransactionBatchSize, w.config.Options.MaxBufferSize)
	if int64(len(ids)) > limit {
		return invalid("batch exceeds configured transaction/work-slot bound")
	}
	owned := make([]bson.RawValue, 0, len(ids))
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		if id.Type == 0 || id.Validate() != nil {
			return invalid("ID must be a complete BSON value, including explicit null")
		}
		// The type byte and original value body are the exact, lossless key.
		key := string([]byte{byte(id.Type)}) + string(id.Value)
		if !seen[key] {
			seen[key] = true
			id.Value = append([]byte(nil), id.Value...)
			owned = append(owned, id)
		}
	}
	w.causal = laterTimestamp(w.causal, required)
	return t.applyBatch(ctx, owned)
}

func (t *Tenure) applyBatch(ctx context.Context, ids []bson.RawValue) error {
	w := t.writer
	for attempt := int64(0); attempt < w.config.Options.FlushAttemptLimit; attempt++ {
		err := t.applyAttempt(ctx, ids)
		if errors.Is(err, errGuardExhausted) {
			err = t.updateLease(ctx, true, counterBrokenUpdate())
			t.lost = true
			if err != nil {
				return err
			}
			return setupError(BrokenView, "CounterExhausted: guardSeq", nil)
		}
		if !t.lost && len(ids) > 1 && batchLimitError(err) {
			mid := len(ids) / 2
			if err = t.applyBatch(ctx, ids[:mid]); err != nil {
				return err
			}
			return t.applyBatch(ctx, ids[mid:])
		}
		if err == nil || t.lost || !hasLabel(err, "TransientTransactionError") {
			return err
		}
		if attempt+1 == w.config.Options.FlushAttemptLimit {
			return err
		}
		if err = writerBackoff(ctx, w.config.Options, attempt); err != nil {
			return err
		}
	}
	panic("unreachable transaction retry limit")
}

func writerBackoff(ctx context.Context, options ResolvedOptions, attempt int64) error {
	ceiling := options.RetryMinMs
	for n := int64(0); n < attempt && ceiling < options.RetryMaxMs; n++ {
		ceiling = min(options.RetryMaxMs, ceiling*2)
	}
	timer := time.NewTimer(time.Duration(rand.Int64N(ceiling+1)) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
func hasLabel(err error, label string) bool {
	var server mongo.ServerError
	return errors.As(err, &server) && server.HasErrorLabel(label)
}

func (t *Tenure) applyAttempt(parent context.Context, ids []bson.RawValue) error {
	w := t.writer
	ctx, cancel := context.WithTimeout(parent, w.store.timeout)
	defer cancel()
	s, err := w.session()
	if err != nil {
		return err
	}
	defer s.EndSession(ctx)
	if err = s.StartTransaction(transactionOptions()); err != nil {
		return err
	}
	defer func() {
		// Cancellation of the work context does not cancel cleanup.
		cleanup, done := context.WithTimeout(context.Background(), w.store.timeout)
		defer done()
		_ = s.AbortTransaction(cleanup)
		w.remember(s)
	}()
	sc := mongo.NewSessionContext(ctx, s)
	if err = t.guard(sc); err != nil {
		return err
	}
	for _, id := range ids {
		if err = w.materialize(sc, id); err != nil {
			return err
		}
	}
	if _, err = w.store.db.Collection(leasesCollection).UpdateOne(sc, t.filter(false), mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "lastProgressAt", Value: "$$NOW"}, {Key: "updatedAt", Value: "$$NOW"}}}}}, options.UpdateOne().SetCollation(binaryCollation())); err != nil {
		return err
	}
	// Commit is retried on this exact session/transaction. No later writer can
	// overtake it because the per-view coordinator remains held.
	for attempt := int64(0); ; attempt++ {
		err = s.CommitTransaction(sc)
		if err == nil {
			return nil
		}
		uncertain := hasLabel(err, "UnknownTransactionCommitResult") || mongo.IsNetworkError(err) || mongo.IsTimeout(err) || ctx.Err() != nil
		if !uncertain {
			return err
		}
		if ctx.Err() != nil || attempt+1 >= w.config.Options.FlushAttemptLimit {
			t.lost = true
			return setupError(LeaseLost, "materialization commit outcome unresolved", err)
		}
		if delayErr := writerBackoff(ctx, w.config.Options, attempt); delayErr != nil {
			t.lost = true
			return setupError(LeaseLost, "materialization commit outcome unresolved", err)
		}
	}
}

func (t *Tenure) guard(ctx context.Context) error {
	filter := append(t.filter(true), bson.E{Key: "guardSeq", Value: bson.D{{Key: "$gte", Value: int64(0)}, {Key: "$lt", Value: int64(math.MaxInt64)}}})
	update := mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "guardSeq", Value: bson.D{{Key: "$add", Value: bson.A{"$guardSeq", int64(1)}}}}, {Key: "updatedAt", Value: "$$NOW"}}}}}
	result, err := t.writer.store.db.Collection(leasesCollection).UpdateOne(ctx, filter, update, options.UpdateOne().SetCollation(binaryCollation()))
	if err != nil {
		return err
	}
	if result.MatchedCount != 1 {
		var lease bson.Raw
		err := t.writer.store.db.Collection(leasesCollection).FindOne(ctx, t.filter(true), options.FindOne().SetCollation(binaryCollation())).Decode(&lease)
		if err == nil {
			if n, ok := lease.Lookup("guardSeq").Int64OK(); ok && n == math.MaxInt64 {
				return errGuardExhausted
			}
		}
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
		return t.lostError()
	}
	return nil
}

var errGuardExhausted = errors.New("guard sequence exhausted")

func counterBrokenUpdate() mongo.Pipeline {
	return mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "broken", Value: true}, {Key: "brokenReason", Value: literal("CounterExhausted")}, {Key: "holderReady", Value: false}, {Key: "updatedAt", Value: "$$NOW"}}}}}
}

func batchLimitError(err error) bool {
	var server mongo.ServerError
	if !errors.As(err, &server) || hasLabel(err, "UnknownTransactionCommitResult") {
		return false
	}
	return server.HasErrorCode(10334) || server.HasErrorCode(257) || server.HasErrorCode(388)
}
