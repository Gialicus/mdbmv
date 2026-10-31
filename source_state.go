package mdbmv

import (
	"context"
	"errors"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var errSourceReopen = errors.New("source durable state changed; discard epoch and reopen")

type streamPosition struct {
	collection           string
	generation, revision int64
	refreshGeneration    int64
	position             bson.Raw
}

func (t *Tenure) sourceAuthority() error {
	if t.writer.brokenCause != nil {
		return t.writer.brokenError()
	}
	if t.lost {
		return t.lostError()
	}
	return nil
}
func (t *Tenure) readStreamResume(ctx context.Context, collection string) (bson.Raw, error) {
	w := t.writer
	var r bson.Raw
	err := w.store.db.Collection(resumesCollection).FindOne(ctx, bson.D{{Key: "viewName", Value: w.config.ViewName}, {Key: "collection", Value: collection}}, options.FindOne().SetCollation(binaryCollation())).Decode(&r)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, setupError(StateMismatch, "stream resume record missing: "+collection+"", err)
	}
	if err != nil {
		return nil, err
	}
	if err = validateResume(r, w.config.Fingerprint()); err != nil {
		return nil, err
	}
	return r, nil
}
func (t *Tenure) checkSourcePhase(ctx context.Context) error {
	var lease bson.Raw
	if err := t.writer.store.db.Collection(leasesCollection).FindOne(ctx, t.filter(true), options.FindOne().SetCollation(binaryCollation())).Decode(&lease); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return t.lostError()
		}
		return err
	}
	needsRefresh, valid := lease.Lookup("needsRefresh").BooleanOK()
	phase, phaseValid := lease.Lookup("refresh", "phase").StringValueOK()
	if !valid || !phaseValid {
		return setupError(StateMismatch, "malformed source phase", nil)
	}
	if needsRefresh || phase != "none" {
		return setupError(RefreshRequired, "source processing requires a complete baseline", nil)
	}
	return nil
}
func (t *Tenure) loadSourcePosition(ctx context.Context) (streamPosition, error) {
	return t.loadStreamPosition(ctx, t.writer.config.Source.Collection)
}
func (t *Tenure) loadStreamPosition(ctx context.Context, collection string) (streamPosition, error) {
	w := t.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	var state streamPosition
	if err := t.sourceAuthority(); err != nil {
		return state, err
	}
	if err := w.compatible(ctx); err != nil {
		w.rejectIncompatible(ctx, err)
		return state, err
	}
	bounded, cancel := context.WithTimeout(ctx, w.store.timeout)
	defer cancel()
	if err := t.checkSourcePhase(bounded); err != nil {
		return state, err
	}
	r, err := t.readStreamResume(bounded, collection)
	if err != nil {
		return state, err
	}
	state = streamPosition{collection: collection, generation: r.Lookup("resumeGeneration").Int64(), revision: r.Lookup("revision").Int64(), position: append(bson.Raw(nil), r.Lookup("position").Document()...)}
	if state.position.Lookup("kind").StringValue() == "uninitialized" {
		return state, setupError(RefreshRequired, "source position is uninitialized", nil)
	}
	return state, nil
}

// Called in the guarded transaction: refresh and checkpoint transitions cannot
// race this check and then commit before this materialization.
func (t *Tenure) checkStreamPosition(ctx context.Context, s streamPosition) error {
	if err := t.checkProcessingPhase(ctx, s); err != nil {
		return err
	}
	r, err := t.readStreamResume(ctx, t.positionCollection(s))
	if err != nil {
		return err
	}
	if r.Lookup("resumeGeneration").Int64() != s.generation || r.Lookup("revision").Int64() != s.revision {
		return errSourceReopen
	}
	return nil
}
func (t *Tenure) applyStreamBatch(ctx context.Context, ids []bson.RawValue, required bson.Timestamp, state streamPosition) error {
	w := t.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := t.sourceAuthority(); err != nil {
		return err
	}
	w.causal = laterTimestamp(w.causal, required)
	return t.streamBatch(ctx, ids, state)
}
func (t *Tenure) streamBatch(ctx context.Context, ids []bson.RawValue, state streamPosition) error {
	w := t.writer
	err := t.transaction(ctx, func(ctx context.Context) error {
		if err := t.checkStreamPosition(ctx, state); err != nil {
			return err
		}
		for _, id := range ids {
			if err := w.materialize(ctx, id); err != nil {
				return err
			}
		}
		return t.markProgress(ctx)
	})
	if !t.lost && len(ids) > 1 && batchLimitError(err) {
		mid := len(ids) / 2
		if err = t.streamBatch(ctx, ids[:mid], state); err != nil {
			return err
		}
		return t.streamBatch(ctx, ids[mid:], state)
	}
	return err
}
func (t *Tenure) checkpointStream(ctx context.Context, state streamPosition, token bson.Raw, commitID string) error {
	w := t.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := t.sourceAuthority(); err != nil {
		return err
	}
	if state.revision == math.MaxInt64 {
		return errGuardExhausted
	}
	err := t.transaction(ctx, func(ctx context.Context) error {
		if err := t.checkProcessingPhase(ctx, state); err != nil {
			return err
		}
		filter := bson.D{{Key: "viewName", Value: w.config.ViewName}, {Key: "collection", Value: t.positionCollection(state)}, {Key: "resumeGeneration", Value: state.generation}, {Key: "revision", Value: state.revision}, {Key: "schemaVersion", Value: int32(2)}, {Key: "configFingerprint", Value: w.config.Fingerprint()}}
		set := bson.D{{Key: "position", Value: literal(bson.D{{Key: "kind", Value: "resumeAfter"}, {Key: "value", Value: token}})}, {Key: "revision", Value: literal(state.revision + 1)}, {Key: "lastCommitId", Value: literal(commitID)}, {Key: "updatedAt", Value: "$$NOW"}}
		result, err := w.store.db.Collection(resumesCollection).UpdateOne(ctx, filter, mongo.Pipeline{bson.D{{Key: "$set", Value: set}}}, options.UpdateOne().SetCollation(binaryCollation()))
		if err != nil {
			return err
		}
		if result.MatchedCount != 1 {
			return errSourceReopen
		}
		return t.markProgress(ctx)
	})
	if !errors.Is(err, errSourceReopen) {
		return err
	}
	// The aborted conditional transaction proves nothing. Re-read majority state
	// outside its session, adopting only this logical checkpoint's own commit ID.
	bounded, cancel := context.WithTimeout(ctx, w.store.timeout)
	defer cancel()
	r, readErr := t.readStreamResume(bounded, t.positionCollection(state))
	if readErr != nil {
		return readErr
	}
	if id, ok := r.Lookup("lastCommitId").StringValueOK(); r.Lookup("resumeGeneration").Int64() == state.generation && ok && id == commitID {
		return nil
	}
	return errSourceReopen
}

func (t *Tenure) positionCollection(s streamPosition) string {
	if s.collection != "" {
		return s.collection
	}
	return t.writer.config.Source.Collection
}

func (t *Tenure) checkProcessingPhase(ctx context.Context, s streamPosition) error {
	if s.refreshGeneration == 0 {
		return t.checkSourcePhase(ctx)
	}
	var lease bson.Raw
	if err := t.writer.store.db.Collection(leasesCollection).FindOne(ctx, t.filter(true)).Decode(&lease); err != nil {
		return err
	}
	if lease.Lookup("refreshGeneration").Int64() != s.refreshGeneration {
		return setupError(RefreshRequired, "refresh generation changed", nil)
	}
	phase := lease.Lookup("refresh", "phase").StringValue()
	if phase != "none" && phase != "catchingUp" {
		return setupError(RefreshRequired, "incremental processing blocked by refresh", nil)
	}
	return nil
}
