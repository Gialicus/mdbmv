package mdbmv

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Renew extends an unexpired tenure using server time. Any unconfirmed result
// revokes local authority; a later successful server write cannot restore it.
func (t *Tenure) Renew(ctx context.Context, summary LeaseSummary) error {
	w := t.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.brokenCause != nil {
		return w.brokenError()
	}
	if t.lost {
		return t.lostError()
	}
	set := bson.D{{Key: "expiresAt", Value: w.expiry()}, {Key: "lastHeartbeatAt", Value: "$$NOW"}, {Key: "updatedAt", Value: "$$NOW"}, {Key: "holderReady", Value: summary.Ready}, {Key: "workPending", Value: summary.WorkPending}, {Key: "progressExpected", Value: summary.ProgressExpected}}
	if t.runtime != nil && summary.ProgressExpected {
		// A newly runnable window must not inherit an idle item's old timestamp.
		set = append(set, bson.E{Key: "lastProgressAt", Value: bson.D{{Key: "$cond", Value: bson.A{"$progressExpected", "$lastProgressAt", "$$NOW"}}}})
	}
	if t.viewRun != nil {
		// Run owns baseline completeness. A caller's cached summary cannot make
		// a partially rebuilt view ready, including across refresh transitions.
		for i := range set {
			if set[i].Key == "holderReady" {
				set[i].Value = bson.D{{Key: "$and", Value: bson.A{summary.Ready, bson.D{{Key: "$eq", Value: bson.A{"$refresh.phase", "none"}}}, bson.D{{Key: "$eq", Value: bson.A{"$needsRefresh", false}}}}}}
			}
		}
	}
	if t.runtime != nil {
		age := bson.D{{Key: "$subtract", Value: bson.A{"$$NOW", "$lastProgressAt"}}}
		overdue := bson.D{{Key: "$gte", Value: bson.A{age, max(2*w.config.Options.LockRenewIntervalMs, 2*w.config.Options.OperationTimeoutMs)}}}
		stalled := bson.D{{Key: "$and", Value: bson.A{"$progressExpected", summary.ProgressExpected, overdue}}}
		safe := bson.D{{Key: "$not", Value: bson.A{stalled}}}
		for i := range set {
			if set[i].Key == "holderReady" {
				set[i].Value = bson.D{{Key: "$and", Value: bson.A{set[i].Value, safe}}}
			}
		}
	}

	return t.updateLease(ctx, true, mongo.Pipeline{bson.D{{Key: "$set", Value: set}}})
}

// Release relinquishes only this holder/fence. It preserves recovery state.
func (t *Tenure) Release(ctx context.Context) error {
	w := t.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	if t.lost {
		return t.lostError()
	}
	err := t.updateLease(ctx, false, releaseUpdate())
	t.revoke()
	return err
}

func (t *Tenure) updateLease(ctx context.Context, unexpired bool, update mongo.Pipeline) error {
	w := t.writer
	ctx, cancel := context.WithTimeout(ctx, w.store.timeout)
	defer cancel()
	s, err := w.session()
	if err != nil {
		t.revoke()
		return setupError(LeaseLost, "cannot confirm lease operation", err)
	}
	defer s.EndSession(ctx)
	filter := t.filter(unexpired)
	if !unexpired {
		filter = bson.D{{Key: "_id", Value: w.config.ViewName}, {Key: "holder", Value: t.holder}, {Key: "fence", Value: t.fence}}
	}
	result, err := w.store.db.Collection(leasesCollection).UpdateOne(mongo.NewSessionContext(ctx, s), filter, update, options.UpdateOne().SetCollation(binaryCollation()))
	w.remember(s)
	if err != nil {
		t.revoke()
		return setupError(LeaseLost, "cannot confirm lease operation", err)
	}
	if result.MatchedCount != 1 {
		return t.lostError()
	}
	return nil
}

func releaseUpdate() mongo.Pipeline {
	return mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "holder", Value: nil}, {Key: "expiresAt", Value: bson.DateTime(0)}, {Key: "holderReady", Value: false}, {Key: "updatedAt", Value: "$$NOW"}}}}}
}
