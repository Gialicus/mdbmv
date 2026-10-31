package mdbmv

import (
	"bytes"
	"context"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// RepairOptions pins the operator's observed fencing epoch. RebindInputs
// explicitly authorizes replacement input UUIDs, after all instances and DDL
// have stopped. Configuration/schema migrations are not supported by Repair.
type RepairOptions struct {
	ExpectedFence int64
	RebindInputs  bool
}

// Repair is an offline maintenance operation for an existing broken view. It
// validates deployment, namespaces, indexes and durable state before atomically
// resetting every stream and increasing fencing counters. Stop every engine
// instance and concurrent DDL first; repair never cancels a live lease holder.
// Restart with new Writers after success: known local failures stay sticky.
func Repair(ctx context.Context, database *mongo.Database, config Config, repair RepairOptions) error {
	if repair.ExpectedFence < 0 {
		return invalid("expected fence must be nonnegative")
	}
	w, err := NewWriter(database, config)
	if err != nil {
		return err
	}
	actual, err := w.preflight(ctx)
	if err != nil {
		return err
	}
	return w.store.transaction(ctx, func(ctx context.Context) error {
		var lease bson.Raw
		if err := w.store.db.Collection(leasesCollection).FindOne(ctx, idFilter(w.config.ViewName)).Decode(&lease); err != nil {
			return err
		}
		old := setupView{config: w.config}
		inputs, ok := lease.Lookup("inputIdentities").ArrayOK()
		if !ok {
			return setupError(StateMismatch, "repair requires complete input identities", nil)
		}
		entries, err := inputs.Values()
		if err != nil || len(entries) != len(actual.identities) {
			return setupError(StateMismatch, "repair requires the configured input set", err)
		}
		for i, entry := range entries {
			doc, ok := entry.DocumentOK()
			if !ok {
				return setupError(StateMismatch, "malformed repair input identity", nil)
			}
			name, nameOK := doc.Lookup("collection").StringValueOK()
			subtype, data, uuidOK := doc.Lookup("uuid").BinaryOK()
			if !nameOK || name != actual.identities[i].Collection || !uuidOK || subtype != 4 || len(data) != 16 {
				return setupError(StateMismatch, "malformed repair input identity", nil)
			}
			old.identities = append(old.identities, inputIdentity{Collection: name, UUID: bson.Binary{Subtype: subtype, Data: data}})
			if !repair.RebindInputs && !bytes.Equal(data, actual.identities[i].UUID.Data) {
				return setupError(StateMismatch, "replacement input UUID requires explicit RebindInputs", nil)
			}
		}
		exists, err := w.store.readState(ctx, old)
		if err != nil {
			return err
		}
		if !exists {
			return setupError(StateMismatch, "repair requires existing durable state", nil)
		}
		if !lease.Lookup("broken").Boolean() || lease.Lookup("fence").Int64() != repair.ExpectedFence {
			return setupError(StateMismatch, "repair requires the observed broken fence", nil)
		}
		for _, key := range []string{"fence", "guardSeq", "refreshGeneration"} {
			if lease.Lookup(key).Int64() == math.MaxInt64 {
				return setupError(BrokenView, "CounterExhausted: maintenance cannot reset counters", nil)
			}
		}
		// Maintenance has its own conditional guard because normal transactions
		// correctly refuse broken state. Incrementing the fence invalidates old work.
		filter := bson.D{{Key: "_id", Value: w.config.ViewName}, {Key: "schemaVersion", Value: int32(2)}, {Key: "configFingerprint", Value: w.config.Fingerprint()}, {Key: "broken", Value: true}, {Key: "fence", Value: repair.ExpectedFence}, {Key: "$expr", Value: bson.D{{Key: "$lte", Value: bson.A{"$expiresAt", "$$NOW"}}}}}
		set := bson.D{{Key: "fence", Value: repair.ExpectedFence + 1}, {Key: "guardSeq", Value: lease.Lookup("guardSeq").Int64() + 1}, {Key: "refreshGeneration", Value: lease.Lookup("refreshGeneration").Int64() + 1}, {Key: "inputIdentities", Value: literal(actual.identities)}, {Key: "broken", Value: false}, {Key: "brokenReason", Value: nil}, {Key: "needsRefresh", Value: true}, {Key: "holder", Value: nil}, {Key: "expiresAt", Value: bson.DateTime(0)}, {Key: "holderReady", Value: false}, {Key: "workPending", Value: false}, {Key: "progressExpected", Value: false}, {Key: "refresh", Value: literal(bson.D{{Key: "phase", Value: "none"}, {Key: "boundary", Value: nil}})}, {Key: "updatedAt", Value: "$$NOW"}}
		result, err := w.store.db.Collection(leasesCollection).UpdateOne(ctx, filter, mongo.Pipeline{bson.D{{Key: "$set", Value: set}}}, options.UpdateOne().SetCollation(binaryCollation()))
		if err != nil {
			return err
		}
		if result.MatchedCount != 1 {
			return setupError(StateMismatch, "repair requires an expired, unchanged broken lease", nil)
		}
		for _, identity := range actual.identities {
			r, err := (&Tenure{writer: w}).readStreamResume(ctx, identity.Collection)
			if err != nil {
				return err
			}
			generation := r.Lookup("resumeGeneration").Int64()
			if generation == math.MaxInt64 {
				return setupError(BrokenView, "CounterExhausted: resume generation", nil)
			}
			filter := bson.D{{Key: "_id", Value: r.Lookup("_id")}, {Key: "resumeGeneration", Value: generation}, {Key: "revision", Value: r.Lookup("revision")}}
			set := bson.D{{Key: "resumeGeneration", Value: generation + 1}, {Key: "revision", Value: int64(0)}, {Key: "position", Value: literal(bson.D{{Key: "kind", Value: "uninitialized"}})}, {Key: "lastCommitId", Value: nil}, {Key: "updatedAt", Value: "$$NOW"}}
			result, err := w.store.db.Collection(resumesCollection).UpdateOne(ctx, filter, mongo.Pipeline{bson.D{{Key: "$set", Value: set}}})
			if err != nil {
				return err
			}
			if result.MatchedCount != 1 {
				return setupError(StateMismatch, "resume changed during repair", nil)
			}
		}
		return nil
	})
}
