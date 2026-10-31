package mdbmv

import (
	"context"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (t *Tenure) refreshTransaction(ctx context.Context, generation int64, phase string, work func(context.Context) error) error {
	w := t.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := t.sourceAuthority(); err != nil {
		return err
	}
	if err := w.compatible(ctx); err != nil {
		return err
	}
	return t.transaction(ctx, func(ctx context.Context) error {
		if err := t.checkRefresh(ctx, generation, phase); err != nil {
			return err
		}
		if err := work(ctx); err != nil {
			return err
		}
		return t.markProgress(ctx)
	})
}

func (t *Tenure) checkRefresh(ctx context.Context, generation int64, phase string) error {
	var lease bson.Raw
	if err := t.writer.store.db.Collection(leasesCollection).FindOne(ctx, t.filter(true)).Decode(&lease); err != nil {
		return err
	}
	if lease.Lookup("refreshGeneration").Int64() != generation || lease.Lookup("refresh", "phase").StringValue() != phase {
		return setupError(RefreshRequired, "refresh generation or phase changed", nil)
	}
	return nil
}

func (t *Tenure) prepareRefresh(ctx context.Context) (int64, bson.Timestamp, error) {
	w := t.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := t.sourceAuthority(); err != nil {
		return 0, bson.Timestamp{}, err
	}
	if err := w.compatible(ctx); err != nil {
		return 0, bson.Timestamp{}, err
	}
	var generation int64
	err := t.transaction(ctx, func(ctx context.Context) error {
		var lease bson.Raw
		if err := w.store.db.Collection(leasesCollection).FindOne(ctx, t.filter(true)).Decode(&lease); err != nil {
			return err
		}
		generation = lease.Lookup("refreshGeneration").Int64()
		if generation == math.MaxInt64 {
			return errGuardExhausted
		}
		generation++
		for _, name := range observedCollections(w.config) {
			r, err := t.writer.readStreamResume(ctx, name)
			if err != nil {
				return err
			}
			g := r.Lookup("resumeGeneration").Int64()
			if g == math.MaxInt64 {
				return errGuardExhausted
			}
			filter := bson.D{{Key: "viewName", Value: w.config.ViewName}, {Key: "collection", Value: name}, {Key: "resumeGeneration", Value: g}, {Key: "revision", Value: r.Lookup("revision")}, {Key: "configFingerprint", Value: w.config.Fingerprint()}, {Key: "schemaVersion", Value: int32(2)}}
			set := bson.D{{Key: "resumeGeneration", Value: g + 1}, {Key: "revision", Value: int64(0)}, {Key: "position", Value: literal(bson.D{{Key: "kind", Value: "uninitialized"}})}, {Key: "lastCommitId", Value: nil}, {Key: "updatedAt", Value: "$$NOW"}}
			result, err := w.store.db.Collection(resumesCollection).UpdateOne(ctx, filter, mongo.Pipeline{bson.D{{Key: "$set", Value: set}}}, options.UpdateOne().SetCollation(binaryCollation()))
			if err != nil {
				return err
			}
			if result.MatchedCount != 1 {
				return setupError(StateMismatch, "resume changed during prepare", nil)
			}
		}
		filter := append(t.filter(false), bson.E{Key: "refreshGeneration", Value: generation - 1})
		set := bson.D{{Key: "refreshGeneration", Value: generation}, {Key: "needsRefresh", Value: true}, {Key: "holderReady", Value: false}, {Key: "refresh", Value: literal(bson.D{{Key: "phase", Value: "preparing"}, {Key: "boundary", Value: nil}})}, {Key: "lastProgressAt", Value: "$$NOW"}}
		result, err := w.store.db.Collection(leasesCollection).UpdateOne(ctx, filter, mongo.Pipeline{bson.D{{Key: "$set", Value: set}}})
		if err == nil && result.MatchedCount != 1 {
			return setupError(RefreshRequired, "refresh changed during prepare", nil)
		}
		return err
	})
	// transaction remembers the acknowledged prepare session's operationTime.
	if err == nil {
		if t.runtime != nil {
			t.runtime.emit(Event{Kind: "refresh_phase", ViewName: w.config.ViewName, Phase: "preparing", Metric: "refresh_total", Value: 1})
		}
	}
	return generation, w.causal, err
}

func (t *Tenure) persistBoundary(ctx context.Context, generation int64, boundary bson.Timestamp) error {
	return t.refreshTransaction(ctx, generation, "preparing", func(ctx context.Context) error {
		for _, name := range observedCollections(t.writer.config) {
			r, err := t.writer.readStreamResume(ctx, name)
			if err != nil {
				return err
			}
			if r.Lookup("position", "kind").StringValue() != "uninitialized" || r.Lookup("revision").Int64() != 0 {
				return setupError(StateMismatch, "resume changed before boundary", nil)
			}
			filter := bson.D{{Key: "viewName", Value: t.writer.config.ViewName}, {Key: "collection", Value: name}, {Key: "resumeGeneration", Value: r.Lookup("resumeGeneration")}, {Key: "revision", Value: int64(0)}}
			result, err := t.writer.store.db.Collection(resumesCollection).UpdateOne(ctx, filter, mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "position", Value: literal(bson.D{{Key: "kind", Value: "operationTime"}, {Key: "value", Value: boundary}})}, {Key: "updatedAt", Value: "$$NOW"}}}}})
			if err != nil {
				return err
			}
			if result.MatchedCount != 1 {
				return setupError(StateMismatch, "resume changed before boundary", nil)
			}
		}
		return t.setRefreshPhase(ctx, "scanning", &boundary)
	})
}

func (t *Tenure) setRefreshPhase(ctx context.Context, phase string, boundary *bson.Timestamp) error {
	set := bson.D{{Key: "refresh.phase", Value: literal(phase)}, {Key: "needsRefresh", Value: phase != "none"}, {Key: "holderReady", Value: false}}
	if boundary != nil {
		set = append(set, bson.E{Key: "refresh.boundary", Value: *boundary})
	}
	result, err := t.writer.store.db.Collection(leasesCollection).UpdateOne(ctx, t.filter(false), mongo.Pipeline{bson.D{{Key: "$set", Value: set}}})
	if err == nil && result.MatchedCount != 1 {
		return t.lostError()
	}
	if err == nil {
		if t.runtime != nil {
			t.runtime.emit(Event{Kind: "refresh_phase", ViewName: t.writer.config.ViewName, Phase: phase})
		}
	}
	return err
}

func (t *Tenure) scanRefresh(ctx context.Context, generation int64, boundary bson.Timestamp, collection, phase string) error {
	w := t.writer
	w.mu.Lock()
	w.causal = laterTimestamp(w.causal, boundary)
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
	// An ascending index cursor spans BSON types, unlike type-bracketed keysets.
	idField := "_id"
	filter := bson.D{}
	if collection == deadLettersCollection {
		idField = "sourceId"
		filter = bson.D{{Key: "viewName", Value: w.config.ViewName}, {Key: "resolved", Value: false}}
	}
	cursor, err := w.store.db.Collection(collection).Find(bounded, filter, options.Find().SetProjection(bson.D{{Key: idField, Value: 1}}).SetSort(bson.D{{Key: "_id", Value: 1}}).SetHint("_id_").SetCollation(binaryCollation()).SetBatchSize(1))
	cancel()
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := t.cleanupContext()
		defer cancel()
		t.cleanupError(cursor.Close(cleanup))
	}()
	for {
		bounded, cancel = context.WithTimeout(sc, w.store.timeout)
		next := cursor.Next(bounded)
		cancel()
		if !next {
			return cursor.Err()
		}
		id := cursor.Current.Lookup(idField)
		if id.Type == 0 {
			return setupError(StateMismatch, "refresh ID missing", nil)
		}
		w.mu.Lock()
		err = t.sourceAuthority()
		if err == nil {
			err = w.compatible(ctx)
		}
		if err == nil {
			work := documentWork{ids: []bson.RawValue{id}, origin: w.config.Source.Collection, check: func(ctx context.Context) error { return t.checkRefresh(ctx, generation, phase) }}
			err = work.apply(ctx, t)
		}
		err = classifySourceError(err)
		w.rejectIncompatible(ctx, err)
		w.mu.Unlock()
		if err != nil {
			return err
		}
	}
}
