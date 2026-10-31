package mdbmv

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// Writer coordinates one view's database operations. Create one writer per view
// per lifecycle, after Setup. It borrows the database and launches no tasks.
// All tenures from a writer share serialization and the causal chain.
type Writer struct {
	runtime     *runtimeView
	mu          sync.Mutex
	store       setupDatabase
	config      NormalizedConfig
	causal      bson.Timestamp
	current     *Tenure
	brokenCause error
}

// Tenure is an immutable holder/fence pair with locally revocable authority.
// A lost tenure cannot be reused, even if the same holder reacquires the lease.
type Tenure struct {
	runtime       *runtimeView
	writer        *Writer
	holder        string
	fence         int64
	lost          bool               // protected by writer.mu
	sourceRunning bool               // protected by writer.mu
	sourceCancel  context.CancelFunc // protected by writer.mu
	viewRun       *viewRun           // protected by writer.mu
	lookupRuns    map[string]*sourceRun
	sourceRun     sourceRun // accessed only by the single active RunSource call
}

// LeaseSummary is the caller's cached observation, persisted on renewal.
type LeaseSummary struct {
	Ready, WorkPending, ProgressExpected bool
}

// NewWriter validates and copies config. Setup must already have succeeded for
// the entire configuration set; acquisition rechecks durable compatibility.
func NewWriter(database *mongo.Database, config Config) (*Writer, error) {
	configs, err := NormalizeConfigs([]Config{config})
	if err != nil {
		return nil, err
	}
	if database == nil {
		return nil, invalid("database is required")
	}
	c := configs[0]
	db := database.Client().Database(database.Name(), options.Database().SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.Majority()).SetReadPreference(readpref.Primary()))
	return &Writer{config: c, store: setupDatabase{db: db, timeout: time.Duration(c.Options.OperationTimeoutMs) * time.Millisecond, joinFields: joinFields(configs)}}, nil
}

func literal(v any) bson.D                { return bson.D{{Key: "$literal", Value: v}} }
func binaryCollation() *options.Collation { return &options.Collation{Locale: "simple"} }
func idFilter(id any) bson.D              { return bson.D{{Key: "_id", Value: id}} }

func (w *Writer) remember(s *mongo.Session) {
	if ts := s.OperationTime(); ts != nil {
		w.causal = laterTimestamp(w.causal, *ts)
	}
}
func laterTimestamp(a, b bson.Timestamp) bson.Timestamp {
	if b.T > a.T || b.T == a.T && b.I > a.I {
		return b
	}
	return a
}
func (w *Writer) session() (*mongo.Session, error) {
	s, err := w.store.db.Client().StartSession(options.Session().SetCausalConsistency(true))
	if err != nil {
		return nil, err
	}
	if w.causal != (bson.Timestamp{}) {
		// The driver retains this pointer. Give each session its own timestamp:
		// enumeration runs outside mu while other streams advance w.causal.
		causal := w.causal
		if err = s.AdvanceOperationTime(&causal); err != nil {
			s.EndSession(context.Background())
			return nil, err
		}
	}
	return s, nil
}

// compatible performs read-only preflight, including the complete resume set.
// It never initializes or repairs missing durable state.
func (w *Writer) preflight(ctx context.Context) (setupView, error) {
	s := &w.store
	if err := s.deployment(ctx, []NormalizedConfig{w.config}); err != nil {
		return setupView{}, err
	}
	v := setupView{config: w.config}
	for _, name := range observedCollections(w.config) {
		metadata, err := s.collection(ctx, name, true, false)
		if err != nil {
			return setupView{}, err
		}
		v.identities = append(v.identities, inputIdentity{Collection: name, UUID: *metadata.UUID})
	}
	for _, name := range ownedCollections([]NormalizedConfig{w.config}) {
		metadata, err := s.collection(ctx, name, true, true)
		if err != nil {
			return setupView{}, err
		}
		if metadata == nil {
			return setupView{}, setupError(StateMismatch, "engine-owned collection missing", nil)
		}
		found, err := s.checkIndexes(ctx, name)
		if err != nil {
			return setupView{}, err
		}
		for _, required := range requiredIndexes(name) {
			if !found[required.name] {
				return setupView{}, setupError(StateMismatch, "required index missing", nil)
			}
		}
	}
	return v, nil
}

func (w *Writer) compatible(ctx context.Context) error {
	v, err := w.preflight(ctx)
	if err != nil {
		return err
	}
	exists, err := w.store.inspectState(ctx, v)
	if err != nil {
		return preserveSetupError(err, "cannot inspect writer state")
	}
	if !exists {
		return setupError(StateMismatch, "lease missing; run Setup first", nil)
	}
	return nil
}

// Acquire atomically starts a new tenure, or returns NotLeader. instanceID must
// identify this lifecycle globally; it is always inserted as a literal value.
func (w *Writer) Acquire(ctx context.Context, instanceID string) (*Tenure, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if instanceID == "" {
		return nil, invalid("instance identifier is required")
	}
	if w.brokenCause != nil {
		return nil, w.brokenError()
	}
	if err := w.compatible(ctx); err != nil {
		w.rejectIncompatible(ctx, err)
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, w.store.timeout)
	defer cancel()
	s, err := w.session()
	if err != nil {
		return nil, err
	}
	defer s.EndSession(ctx)
	sc := mongo.NewSessionContext(ctx, s)
	filter := append(w.acquisitionFilter(), bson.E{Key: "fence", Value: bson.D{{Key: "$lt", Value: int64(math.MaxInt64)}}})
	set := bson.D{{Key: "holder", Value: literal(instanceID)}, {Key: "fence", Value: bson.D{{Key: "$add", Value: bson.A{"$fence", int64(1)}}}}, {Key: "expiresAt", Value: w.expiry()}, {Key: "holderReady", Value: false}, {Key: "workPending", Value: false}, {Key: "progressExpected", Value: false}, {Key: "lastHeartbeatAt", Value: "$$NOW"}, {Key: "lastProgressAt", Value: "$$NOW"}, {Key: "updatedAt", Value: "$$NOW"}}
	var lease bson.Raw
	err = w.store.db.Collection(leasesCollection).FindOneAndUpdate(sc, filter, mongo.Pipeline{bson.D{{Key: "$set", Value: set}}}, options.FindOneAndUpdate().SetReturnDocument(options.After).SetCollation(binaryCollation())).Decode(&lease)
	w.remember(s)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, w.acquisitionMiss(sc)
	}
	if err != nil {
		return nil, err
	}
	tenure := &Tenure{writer: w, holder: instanceID, fence: lease.Lookup("fence").Int64()}
	if w.current != nil {
		w.current.revoke()
	}
	w.current = tenure
	return tenure, nil
}

func (w *Writer) expiry() bson.D {
	return bson.D{{Key: "$add", Value: bson.A{"$$NOW", w.config.Options.LockTtlSeconds * 1000}}}
}
func (w *Writer) acquisitionMiss(ctx context.Context) error {
	var lease bson.Raw
	if err := w.store.db.Collection(leasesCollection).FindOne(ctx, idFilter(w.config.ViewName), options.FindOne().SetCollation(binaryCollation())).Decode(&lease); err != nil {
		return err
	}
	if broken, ok := lease.Lookup("broken").BooleanOK(); ok && broken {
		return setupError(BrokenView, "view requires operator repair", nil)
	}
	if fence, ok := lease.Lookup("fence").Int64OK(); ok && fence == math.MaxInt64 {
		eligible := append(w.acquisitionFilter(), bson.E{Key: "fence", Value: int64(math.MaxInt64)})
		result, err := w.store.db.Collection(leasesCollection).UpdateOne(ctx, eligible, counterBrokenUpdate(), options.UpdateOne().SetCollation(binaryCollation()))
		if err != nil {
			return err
		}
		if result.MatchedCount == 1 {
			return setupError(BrokenView, "CounterExhausted: fence", nil)
		}
	}

	return setupError(NotLeader, "lease is held by another tenure", nil)
}

// Fence identifies this tenure; it never changes on renewal.
func (t *Tenure) Fence() int64 { return t.fence }
func (t *Tenure) filter(unexpired bool) bson.D {
	w := t.writer
	f := bson.D{{Key: "_id", Value: w.config.ViewName}, {Key: "holder", Value: t.holder}, {Key: "fence", Value: t.fence}, {Key: "schemaVersion", Value: int32(2)}, {Key: "configFingerprint", Value: w.config.Fingerprint()}, {Key: "broken", Value: false}}
	if unexpired {
		f = append(f, bson.E{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$expiresAt", "$$NOW"}}}})
	}
	return f
}
func (t *Tenure) lostError() error {
	t.revoke()
	return setupError(LeaseLost, "tenure no longer authorizes work", nil)
}

func (w *Writer) acquisitionFilter() bson.D {
	return bson.D{{Key: "_id", Value: w.config.ViewName}, {Key: "schemaVersion", Value: int32(2)}, {Key: "configFingerprint", Value: w.config.Fingerprint()}, {Key: "broken", Value: false}, {Key: "$expr", Value: bson.D{{Key: "$or", Value: bson.A{bson.D{{Key: "$eq", Value: bson.A{"$holder", nil}}}, bson.D{{Key: "$lte", Value: bson.A{"$expiresAt", "$$NOW"}}}}}}}}
}

// revoke is called under writer.mu; cancellation wakes capacity and idle waits.
func (t *Tenure) revoke() {
	t.lost = true
	if t.runtime != nil {
		t.runtime.mu.Lock()
		t.runtime.authorized = false
		t.runtime.mu.Unlock()
	}
	if t.sourceCancel != nil {
		t.sourceCancel()
	}
}
