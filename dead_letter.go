package mdbmv

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// documentFailure is created only by a projection operation with known origin.
// It is never inferred from an arbitrary server failure or its message.
type documentFailure struct{ class string }

func (e *documentFailure) Error() string { return e.class }

// A work item owns only its bounded batch. Failed dead-letter persistence
// retains the isolation decision until retry or epoch cancellation.
type documentWork struct {
	ids     []bson.RawValue
	origin  string
	check   func(context.Context) error
	pending map[string]string
}

func failureEpisode(view, collection string, id bson.RawValue, class string) string {
	canonical := hex.EncodeToString(append([]byte{byte(id.Type)}, id.Value...))
	sum := sha256.Sum256([]byte("v1|" + view + "|" + collection + "|" + canonical + "|" + class))
	return hex.EncodeToString(sum[:])
}

// The caller holds writer.mu; the failed materialization transaction has already
// aborted. Its phase check must also guard this separate successful transaction.
func (t *Tenure) deadLetter(ctx context.Context, id bson.RawValue, origin, class string, attempts int64, check func(context.Context) error) error {
	w := t.writer
	err := t.transaction(ctx, func(ctx context.Context) error {
		if check != nil {
			if err := check(ctx); err != nil {
				return err
			}
		}
		filter := bson.D{{Key: "viewName", Value: w.config.ViewName}, {Key: "collection", Value: origin}, {Key: "failureEpisode", Value: failureEpisode(w.config.ViewName, origin, id, class)}}
		set := bson.D{
			{Key: "schemaVersion", Value: literal(int32(2))},
			{Key: "sourceId", Value: literal(id)}, {Key: "errorClass", Value: literal(class)},
			{Key: "firstFailureAt", Value: bson.D{{Key: "$ifNull", Value: bson.A{"$firstFailureAt", "$$NOW"}}}},
			{Key: "lastFailureAt", Value: "$$NOW"},
			{Key: "attempts", Value: bson.D{{Key: "$max", Value: bson.A{bson.D{{Key: "$ifNull", Value: bson.A{"$attempts", int64(0)}}}, attempts}}}},
			{Key: "resolved", Value: false}, {Key: "resolvedAt", Value: nil}, {Key: "message", Value: nil},
		}
		_, err := w.store.db.Collection(deadLettersCollection).UpdateOne(ctx, filter, mongo.Pipeline{bson.D{{Key: "$set", Value: set}}}, options.UpdateOne().SetUpsert(true).SetCollation(binaryCollation()))
		if err != nil {
			return classifyInternalError(err)
		}
		return t.markProgress(ctx)
	})
	if err == nil {
		t.runtimeEvent("dead_letter", origin, "dead_letter_total", 1)
	}
	return err
}

// apply runs under writer.mu for each bounded transaction attempt. Retry waits
// belong to the caller, so lease renewal can enter the coordinator between tries.
func (work *documentWork) apply(ctx context.Context, t *Tenure) error {
	if work.pending == nil {
		work.pending = make(map[string]string)
	}
	return work.applyIDs(ctx, t, work.ids)
}

func (work *documentWork) applyIDs(ctx context.Context, t *Tenure, ids []bson.RawValue) error {
	// Resume an already-isolated failure without reclassifying arbitrary IDs.
	if len(work.pending) > 0 {
		for _, id := range ids {
			key := string([]byte{byte(id.Type)}) + string(id.Value)
			if class, ok := work.pending[key]; ok {
				if err := t.deadLetter(ctx, id, work.origin, class, 1, work.check); err != nil {
					return err
				}
				delete(work.pending, key)
			} else if err := work.materialize(ctx, t, []bson.RawValue{id}); err != nil {
				return err
			}
		}
		return nil
	}
	return work.materialize(ctx, t, ids)
}

func (work *documentWork) materialize(ctx context.Context, t *Tenure, ids []bson.RawValue) error {
	var resolved int64
	err := t.transaction(ctx, func(ctx context.Context) error {
		if work.check != nil {
			if err := work.check(ctx); err != nil {
				return err
			}
		}
		for _, id := range ids {
			if err := t.writer.materialize(ctx, id, &resolved); err != nil {
				return err
			}
		}
		return t.markProgress(ctx)
	})
	if err == nil && resolved > 0 {
		t.runtimeEvent("dead_letter_resolved", work.origin, "", resolved)
	}
	if t.lost || err == nil {
		return err
	}
	var document *documentFailure
	attributed := errors.As(err, &document)
	if len(ids) > 1 && (attributed || batchLimitError(err)) {
		mid := len(ids) / 2
		if err := work.applyIDs(ctx, t, ids[:mid]); err != nil {
			return err
		}
		return work.applyIDs(ctx, t, ids[mid:])
	}
	if len(ids) == 1 && attributed {
		id := ids[0]
		key := string([]byte{byte(id.Type)}) + string(id.Value)
		work.pending[key] = document.class
		if err := t.deadLetter(ctx, id, work.origin, document.class, 1, work.check); err != nil {
			return err
		}
		delete(work.pending, key)
		return nil
	}
	return err
}
