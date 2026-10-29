package mdbmv

import (
	"bytes"
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

const (
	leasesCollection      = "_mv_leases"
	resumesCollection     = "_mv_resume_tokens"
	deadLettersCollection = "_mv_dead_letters"
)

type inputIdentity struct {
	Collection string      `bson:"collection"`
	UUID       bson.Binary `bson:"uuid"`
}

type setupView struct {
	config     NormalizedConfig
	identities []inputIdentity
}

func (s *setupDatabase) operation(ctx context.Context, fn func(context.Context) error) error {
	bounded, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return fn(bounded)
}

func (s *setupDatabase) closeCursor(cursor *mongo.Cursor) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	_ = cursor.Close(ctx)
}

func transactionOptions() *options.TransactionOptionsBuilder {
	return options.Transaction().SetReadConcern(readconcern.Snapshot()).SetWriteConcern(writeconcern.Majority()).SetReadPreference(readpref.Primary())
}

func (s *setupDatabase) transaction(ctx context.Context, fn func(context.Context) error) error {
	return s.operation(ctx, func(ctx context.Context) error {
		session, err := s.db.Client().StartSession(options.Session().SetCausalConsistency(true))
		if err != nil {
			return err
		}
		defer session.EndSession(ctx)
		if err = session.StartTransaction(transactionOptions()); err != nil {
			return err
		}
		sessionCtx := mongo.NewSessionContext(ctx, session)
		if err = fn(sessionCtx); err == nil {
			err = session.CommitTransaction(sessionCtx)
		}
		if err != nil {
			cleanup, cancel := context.WithTimeout(context.Background(), s.timeout)
			defer cancel()
			_ = session.AbortTransaction(cleanup)
		}
		return err
	})
}

func (s *setupDatabase) inspectState(ctx context.Context, v setupView) (bool, error) {
	var exists bool
	err := s.transaction(ctx, func(ctx context.Context) error { var err error; exists, err = s.readState(ctx, v); return err })
	return exists, err
}

// readState also runs within the initialization transaction, so an existing
// record can never be overwritten after another initializer wins a race.
func (s *setupDatabase) readState(ctx context.Context, v setupView) (bool, error) {
	var lease bson.Raw
	err := s.db.Collection(leasesCollection).FindOne(ctx, bson.D{{Key: "_id", Value: v.config.ViewName}}, options.FindOne().SetCollation(&options.Collation{Locale: "simple"})).Decode(&lease)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return false, err
	}
	absent := errors.Is(err, mongo.ErrNoDocuments)
	if !absent {
		if err = validateLease(lease, v); err != nil {
			return false, err
		}
	}
	cursor, err := s.db.Collection(resumesCollection).Find(ctx, bson.D{{Key: "viewName", Value: v.config.ViewName}}, options.Find().SetCollation(&options.Collation{Locale: "simple"}).SetBatchSize(1).SetLimit(int64(len(v.identities)+1)))
	if err != nil {
		return false, err
	}
	defer s.closeCursor(cursor)
	seen := map[string]bool{}
	for cursor.Next(ctx) {
		r := cursor.Current
		if err = validateResume(r, v.config.Fingerprint()); err != nil {
			return false, err
		}
		if !absent && !lease.Lookup("needsRefresh").Boolean() && r.Lookup("position", "kind").StringValue() == "uninitialized" {
			return false, setupError(StateMismatch, "uninitialized position without refresh requirement", nil)
		}
		name := r.Lookup("collection").StringValue()
		if seen[name] {
			return false, setupError(StateMismatch, "duplicate resume record", nil)
		}
		seen[name] = true
	}
	if err = cursor.Err(); err != nil {
		return false, err
	}
	if absent {
		if len(seen) != 0 {
			return false, setupError(StateMismatch, "resume state exists without lease", nil)
		}
		if err := s.checkDeadLetters(ctx, v, true); err != nil {
			return false, err
		}
		return false, nil
	}
	if len(seen) != len(v.identities) {
		return false, setupError(StateMismatch, "incomplete or unexpected resume state", nil)
	}
	for _, id := range v.identities {
		if !seen[id.Collection] {
			return false, setupError(StateMismatch, "missing expected resume record", nil)
		}
	}
	if err := s.checkDeadLetters(ctx, v, false); err != nil {
		return false, err
	}
	return true, nil
}

func (s *setupDatabase) checkDeadLetters(ctx context.Context, v setupView, leaseAbsent bool) error {
	cursor, err := s.db.Collection(deadLettersCollection).Find(ctx, bson.D{{Key: "viewName", Value: v.config.ViewName}}, options.Find().SetBatchSize(1).SetCollation(&options.Collation{Locale: "simple"}))
	if err != nil {
		return err
	}
	defer s.closeCursor(cursor)
	for cursor.Next(ctx) {
		r := cursor.Current
		bad := func() error { return setupError(StateMismatch, "malformed or orphaned dead-letter state", nil) }
		version, ok := r.Lookup("schemaVersion").Int32OK()
		if leaseAbsent || !ok || version != 2 {
			return bad()
		}
		if r.Lookup("_id").Type != bson.TypeObjectID || r.Lookup("sourceId").Type == 0 {
			return bad()
		}
		name, ok := r.Lookup("collection").StringValueOK()
		if !ok {
			return bad()
		}
		found := false
		for _, id := range v.identities {
			if name == id.Collection {
				found = true
			}
		}
		if !found {
			return bad()
		}
		for _, key := range []string{"failureEpisode", "errorClass"} {
			text, ok := r.Lookup(key).StringValueOK()
			if !ok || text == "" {
				return bad()
			}
		}
		n, ok := r.Lookup("attempts").Int64OK()
		if !ok || n < 0 {
			return bad()
		}
		for _, key := range []string{"firstFailureAt", "lastFailureAt"} {
			if r.Lookup(key).Type != bson.TypeDateTime {
				return bad()
			}
		}
		if _, ok := r.Lookup("resolved").BooleanOK(); !ok {
			return bad()
		}
		if value := r.Lookup("resolvedAt"); value.Type != bson.TypeNull && value.Type != bson.TypeDateTime {
			return bad()
		}
		if value := r.Lookup("message"); value.Type != bson.TypeNull && value.Type != bson.TypeString {
			return bad()
		}
	}
	return cursor.Err()
}

func validateFingerprint(r bson.Raw, fp string) error {
	value, ok := r.Lookup("configFingerprint").StringValueOK()
	if !ok {
		return setupError(StateMismatch, "missing or malformed fingerprint", nil)
	}
	if value != fp {
		return setupError(ConfigMismatch, "persisted configuration differs", nil)
	}
	version, ok := r.Lookup("schemaVersion").Int32OK()
	if !ok || version != 2 {
		return setupError(StateMismatch, "unsupported persistence schema", nil)
	}
	return nil
}

func validateLease(r bson.Raw, v setupView) error {
	if err := validateFingerprint(r, v.config.Fingerprint()); err != nil {
		return err
	}
	bad := func() error { return setupError(StateMismatch, "malformed lease record", nil) }
	for _, name := range []string{"fence", "guardSeq", "refreshGeneration"} {
		n, ok := r.Lookup(name).Int64OK()
		if !ok || n < 0 {
			return bad()
		}
	}
	for _, name := range []string{"broken", "needsRefresh", "holderReady", "workPending", "progressExpected"} {
		if _, ok := r.Lookup(name).BooleanOK(); !ok {
			return bad()
		}
	}
	for _, name := range []string{"holder", "brokenReason"} {
		if value := r.Lookup(name); value.Type != bson.TypeNull && value.Type != bson.TypeString {
			return bad()
		}
	}
	for _, name := range []string{"expiresAt", "updatedAt"} {
		if r.Lookup(name).Type != bson.TypeDateTime {
			return bad()
		}
	}
	for _, name := range []string{"lastHeartbeatAt", "lastProgressAt"} {
		if value := r.Lookup(name); value.Type != bson.TypeNull && value.Type != bson.TypeDateTime {
			return bad()
		}
	}
	refresh, ok := r.Lookup("refresh").DocumentOK()
	if !ok {
		return bad()
	}
	phase, ok := refresh.Lookup("phase").StringValueOK()
	if !ok {
		return bad()
	}
	switch phase {
	case "none", "preparing", "scanning", "reconciling", "catchingUp":
	default:
		return bad()
	}
	boundary := refresh.Lookup("boundary")
	if boundary.Type != bson.TypeNull && boundary.Type != bson.TypeTimestamp {
		return bad()
	}
	// A completed refresh preserves its boundary for diagnostics (§11.2).
	if (phase == "scanning" || phase == "reconciling" || phase == "catchingUp") && boundary.Type != bson.TypeTimestamp {
		return bad()
	}
	arr, ok := r.Lookup("inputIdentities").ArrayOK()
	if !ok {
		return bad()
	}
	values, err := arr.Values()
	if err != nil || len(values) != len(v.identities) {
		return bad()
	}
	for i, value := range values {
		doc, ok := value.DocumentOK()
		if !ok {
			return bad()
		}
		name, ok := doc.Lookup("collection").StringValueOK()
		if !ok || name != v.identities[i].Collection {
			return bad()
		}
		subtype, data, ok := doc.Lookup("uuid").BinaryOK()
		if !ok || subtype != 4 || !bytes.Equal(data, v.identities[i].UUID.Data) {
			return setupError(StateMismatch, "observed collection identity changed", nil)
		}
	}
	return nil
}

func validateResume(r bson.Raw, fp string) error {
	if err := validateFingerprint(r, fp); err != nil {
		return err
	}
	bad := func() error { return setupError(StateMismatch, "malformed resume record", nil) }
	if r.Lookup("_id").Type != bson.TypeObjectID || r.Lookup("viewName").Type != bson.TypeString || r.Lookup("collection").Type != bson.TypeString || r.Lookup("updatedAt").Type != bson.TypeDateTime {
		return bad()
	}
	for _, name := range []string{"resumeGeneration", "revision"} {
		n, ok := r.Lookup(name).Int64OK()
		if !ok || n < 0 {
			return bad()
		}
	}
	if value := r.Lookup("lastCommitId"); value.Type != bson.TypeNull && value.Type != bson.TypeString {
		return bad()
	}
	position, ok := r.Lookup("position").DocumentOK()
	if !ok {
		return bad()
	}
	kind, ok := position.Lookup("kind").StringValueOK()
	if !ok {
		return bad()
	}
	elems, err := position.Elements()
	if err != nil {
		return bad()
	}
	switch kind {
	case "uninitialized":
		if len(elems) != 1 {
			return bad()
		}
	case "operationTime":
		if len(elems) != 2 || position.Lookup("value").Type != bson.TypeTimestamp {
			return bad()
		}
	case "resumeAfter":
		if len(elems) != 2 || position.Lookup("value").Type != bson.TypeEmbeddedDocument {
			return bad()
		}
	default:
		return bad()
	}
	return nil
}

func initialLease(v setupView) bson.D {
	return bson.D{
		{Key: "_id", Value: v.config.ViewName}, {Key: "schemaVersion", Value: int32(2)}, {Key: "configFingerprint", Value: v.config.Fingerprint()},
		{Key: "inputIdentities", Value: v.identities}, {Key: "holder", Value: nil}, {Key: "fence", Value: int64(0)}, {Key: "expiresAt", Value: bson.DateTime(0)},
		{Key: "guardSeq", Value: int64(0)}, {Key: "broken", Value: false}, {Key: "brokenReason", Value: nil}, {Key: "needsRefresh", Value: true},
		{Key: "refreshGeneration", Value: int64(0)}, {Key: "refresh", Value: bson.D{{Key: "phase", Value: "none"}, {Key: "boundary", Value: nil}}},
		{Key: "holderReady", Value: false}, {Key: "workPending", Value: false}, {Key: "progressExpected", Value: false},
		{Key: "lastHeartbeatAt", Value: nil}, {Key: "lastProgressAt", Value: nil}, {Key: "updatedAt", Value: bson.DateTime(0)},
	}
}

func (s *setupDatabase) initialize(ctx context.Context, v setupView) error {
	err := s.transaction(ctx, func(ctx context.Context) error {
		exists, err := s.readState(ctx, v)
		if err != nil || exists {
			return err
		}
		if _, err = s.db.Collection(leasesCollection).InsertOne(ctx, initialLease(v)); err != nil {
			return err
		}
		for _, id := range v.identities {
			r := bson.D{{Key: "_id", Value: bson.NewObjectID()}, {Key: "schemaVersion", Value: int32(2)}, {Key: "viewName", Value: v.config.ViewName}, {Key: "collection", Value: id.Collection}, {Key: "configFingerprint", Value: v.config.Fingerprint()},
				{Key: "resumeGeneration", Value: int64(0)}, {Key: "revision", Value: int64(0)}, {Key: "position", Value: bson.D{{Key: "kind", Value: "uninitialized"}}}, {Key: "lastCommitId", Value: nil}, {Key: "updatedAt", Value: bson.DateTime(0)}}
			if _, err = s.db.Collection(resumesCollection).InsertOne(ctx, r); err != nil {
				return err
			}
		}
		// Assign server time before making the complete record set visible.
		update := bson.D{{Key: "$currentDate", Value: bson.D{{Key: "updatedAt", Value: true}}}}
		if _, err = s.db.Collection(leasesCollection).UpdateOne(ctx, bson.D{{Key: "_id", Value: v.config.ViewName}}, update, options.UpdateOne().SetCollation(&options.Collation{Locale: "simple"})); err != nil {
			return err
		}
		_, err = s.db.Collection(resumesCollection).UpdateMany(ctx, bson.D{{Key: "viewName", Value: v.config.ViewName}}, update, options.UpdateMany().SetCollation(&options.Collation{Locale: "simple"}))
		return err
	})
	if err == nil {
		return nil
	}
	var public *Error
	if errors.As(err, &public) {
		return err
	}
	// Initialization alone can safely resolve ambiguity by reading/adopting
	// complete compatible state. No existing state is updated or replaced.
	exists, readErr := s.inspectState(ctx, v)
	if readErr == nil && exists {
		return nil
	}
	if errors.As(readErr, &public) {
		return readErr
	}
	return setupError(SetupFailed, "cannot initialize durable state", err)
}
