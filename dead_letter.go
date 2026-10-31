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
type documentFailure struct {
	class string
	cause error
}

func (e *documentFailure) Unwrap() error { return e.cause }

type poisonKey struct{ origin, id string }
type poisonCount struct {
	class    string
	failures int64
}

func (e *documentFailure) Error() string { return e.class }

func failureEpisode(view, collection string, id bson.RawValue, class string) string {
	canonical := hex.EncodeToString(append([]byte{byte(id.Type)}, id.Value...))
	sum := sha256.Sum256([]byte("v1|" + view + "|" + collection + "|" + canonical + "|" + class))
	return hex.EncodeToString(sum[:])
}

// The caller holds writer.mu; the failed materialization transaction has already
// aborted. Its phase check must also guard this separate successful transaction.
func (t *Tenure) deadLetter(ctx context.Context, id bson.RawValue, origin, class string, attempts int64, check func(context.Context) error) error {
	w := t.writer
	return t.transaction(ctx, func(ctx context.Context) error {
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
}

// applyDocuments runs under the view coordinator. Every split and dead-letter
// transaction retains its caller's phase reservation and session causal bound.
func (t *Tenure) applyDocuments(ctx context.Context, ids []bson.RawValue, origin string, check func(context.Context) error) error {
	for {
		err := t.transaction(ctx, func(ctx context.Context) error {
			if check != nil {
				if err := check(ctx); err != nil {
					return err
				}
			}
			for _, id := range ids {
				if err := t.writer.materialize(ctx, id); err != nil {
					return err
				}
			}
			return t.markProgress(ctx)
		})
		if t.lost {
			return err
		}
		if err == nil {
			for _, id := range ids {
				t.forgetPoison(id)
			}
			return nil
		}
		var document *documentFailure
		attributed := errors.As(err, &document)
		if len(ids) > 1 && (attributed || batchLimitError(err)) {
			mid := len(ids) / 2
			if err := t.applyDocuments(ctx, ids[:mid], origin, check); err != nil {
				return err
			}
			return t.applyDocuments(ctx, ids[mid:], origin, check)
		}
		if len(ids) != 1 || !attributed {
			return err
		}
		key := poisonKey{origin: origin, id: string([]byte{byte(ids[0].Type)}) + string(ids[0].Value)}
		if t.poison == nil {
			t.poison = make(map[poisonKey]poisonCount)
		}
		count := t.poison[key]
		if count.class != document.class {
			count = poisonCount{class: document.class}
		}
		count.failures = min(count.failures+1, t.writer.config.Options.PoisonRetries)
		t.poison[key] = count
		if document.class == "UnknownDocument" && count.failures < t.writer.config.Options.PoisonRetries {
			if err := writerBackoff(ctx, t.writer.config.Options, count.failures-1); err != nil {
				return err
			}
			continue
		}
		if err := t.deadLetter(ctx, ids[0], origin, document.class, count.failures, check); err != nil {
			return err
		}
		delete(t.poison, key)
		return nil
	}
}

func (t *Tenure) forgetPoison(id bson.RawValue) {
	raw := string([]byte{byte(id.Type)}) + string(id.Value)
	for key := range t.poison {
		if key.id == raw {
			delete(t.poison, key)
		}
	}
}
