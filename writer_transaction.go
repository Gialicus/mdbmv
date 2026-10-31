package mdbmv

import (
	"context"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (t *Tenure) transaction(parent context.Context, work func(context.Context) error) error {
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
		return classifyInternalError(err)
	}
	if err = work(sc); err != nil {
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
			t.revoke()
			return setupError(LeaseLost, "materialization commit outcome unresolved", err)
		}
		if delayErr := writerBackoff(ctx, w.config.Options, attempt); delayErr != nil {
			t.revoke()
			return setupError(LeaseLost, "materialization commit outcome unresolved", err)
		}
	}
}

func (t *Tenure) markProgress(ctx context.Context) error {
	result, err := t.writer.store.db.Collection(leasesCollection).UpdateOne(ctx, t.filter(false), mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "lastProgressAt", Value: "$$NOW"}, {Key: "updatedAt", Value: "$$NOW"}}}}}, options.UpdateOne().SetCollation(binaryCollation()))
	if err == nil && result.MatchedCount != 1 {
		return t.lostError()
	}
	return err
}
