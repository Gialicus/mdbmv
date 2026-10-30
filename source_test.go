package mdbmv_test

import (
	"bytes"
	"context"
	"errors"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"mdbmv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSourceRequiresCompleteBaseline(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := orderConfig()[0]
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "source")
			requireCode(t, tenure.RunSource(ctx), mdbmv.RefreshRequired)
		})
	}
}

// establishSourceBaseline is fixture preparation for ticket 06's future refresh.
// The source is empty at the persisted boundary; it is not a production shortcut.
func establishSourceBaseline(t *testing.T, ctx context.Context, db *mongo.Database) {
	t.Helper()
	db = db.Client().Database(db.Name(), options.Database().SetWriteConcern(writeconcern.Majority()))
	s, err := db.Client().StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer s.EndSession(ctx)
	sc := mongo.NewSessionContext(ctx, s)
	_, err = db.Collection("_mv_leases").UpdateOne(sc, bson.D{{Key: "_id", Value: "orders_mv"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "needsRefresh", Value: false}}}})
	if err != nil {
		t.Fatal(err)
	}
	boundary := *s.OperationTime()
	_, err = db.Collection("_mv_resume_tokens").UpdateMany(ctx, bson.D{{Key: "viewName", Value: "orders_mv"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "position", Value: bson.D{{Key: "kind", Value: "operationTime"}, {Key: "value", Value: boundary}}}}}})
	if err != nil {
		t.Fatal(err)
	}
}
func sourceResume(t *testing.T, ctx context.Context, db *mongo.Database) bson.Raw {
	t.Helper()
	var r bson.Raw
	if err := db.Collection("_mv_resume_tokens").FindOne(ctx, bson.D{{Key: "viewName", Value: "orders_mv"}, {Key: "collection", Value: "orders"}}).Decode(&r); err != nil {
		t.Fatal(err)
	}
	return r
}
func awaitSource(t *testing.T, ctx context.Context, check func() bool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if check() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("source did not converge:", ctx.Err())
		case <-ticker.C:
		}
	}
}
func runTestSource(t *testing.T, ctx context.Context, tenure *mdbmv.Tenure) (context.CancelFunc, <-chan error) {
	t.Helper()
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- tenure.RunSource(runCtx); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("source task leaked")
		}
	})
	return cancel, done
}
func TestSourceAppliesEventsAndResumesFromDurablePrefix(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := orderConfig()[0]
			config.Options = &mdbmv.Options{DebounceMs: sourceInt(0), ThrottleMs: sourceInt(0)}
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "source")
			cancel, done := runTestSource(t, ctx, tenure)
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "first"}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() > 0 })
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "first")
			revision := sourceResume(t, ctx, db).Lookup("revision").Int64()
			cancel()
			<-done
			if _, err := db.Collection("orders").UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "resumed"}}}}); err != nil {
				t.Fatal(err)
			}
			cancelAgain, _ := runTestSource(t, ctx, tenure)
			defer cancelAgain()
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() > revision })
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "resumed")
		})
	}
}

func sourceInt(n int64) *int64 { return &n }

func TestSourceReleaseStopsIdleReader(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			opened := make(chan struct{}, 1)
			monitor := &event.CommandMonitor{Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
				if e.CommandName == "aggregate" {
					select {
					case opened <- struct{}{}:
					default:
					}
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			config := orderConfig()[0]
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "idle")
			_, done := runTestSource(t, ctx, tenure)
			select {
			case <-opened:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := tenure.Release(ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				requireCode(t, err, mdbmv.LeaseLost)
			case <-time.After(time.Second):
				t.Fatal("lease release did not stop idle reader")
			}
		})
	}
}

func boundedSourceConfig(capacity, batch int64) mdbmv.Config {
	c := orderConfig()[0]
	c.Options = &mdbmv.Options{DebounceMs: sourceInt(30), MaxWaitMs: sourceInt(100), ThrottleMs: sourceInt(0), MaxBufferSize: sourceInt(capacity), FlushTransactionBatchSize: sourceInt(batch), StreamBatchSize: sourceInt(4), MaxInFlightEvents: sourceInt(4), RetryMinMs: sourceInt(1), RetryMaxMs: sourceInt(5), FlushAttemptLimit: sourceInt(2)}
	return c
}
func TestSourceCapacityOneProcessesPrefetchedBatchAndTypedIDs(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			var largest atomic.Int64
			monitor := &event.CommandMonitor{Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
				if e.CommandName != "aggregate" && e.CommandName != "getMore" {
					return
				}
				for _, field := range []string{"firstBatch", "nextBatch"} {
					if a, ok := e.Reply.Lookup("cursor", field).ArrayOK(); ok {
						values, _ := a.Values()
						for old := largest.Load(); int64(len(values)) > old; old = largest.Load() {
							if largest.CompareAndSwap(old, int64(len(values))) {
								break
							}
						}
					}
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			c := boundedSourceConfig(1, 1)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			ids := []any{nil, int32(1), "1", bson.NewObjectID(), bson.D{{Key: "a", Value: 1}}}
			for _, id := range ids {
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "status", Value: "bounded"}}); err != nil {
					t.Fatal(err)
				}
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "capacity-one")
			cancel, _ := runTestSource(t, ctx, tenure)
			defer cancel()
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() == int64(len(ids)) })
			for _, id := range ids {
				assertBSON(t, readOutput(t, ctx, db, id).Lookup("status"), "bounded")
			}
			if largest.Load() < 2 || largest.Load() > 4 {
				t.Fatalf("prefetched batch %d, want 2..4", largest.Load())
			}
		})
	}
}
func TestSourceCrashAfterBatchRetainsPrefixForReplay(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			var enabled atomic.Bool
			var writes atomic.Int64
			barrier := make(chan struct{})
			unblock := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(unblock) })
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if !enabled.Load() || e.CommandName != "aggregate" {
					return
				}
				if _, ok := e.Command.Lookup("txnNumber").Int64OK(); !ok {
					return
				}
				if writes.Add(1) == 2 {
					close(barrier)
					select {
					case <-unblock:
					case <-ctx.Done():
					}
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			c := boundedSourceConfig(4, 1)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			initial := append(bson.Raw(nil), sourceResume(t, ctx, db).Lookup("position").Document()...)
			for _, id := range []int{1, 2, 3} {
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "status", Value: "replayed"}}); err != nil {
					t.Fatal(err)
				}
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "crash")
			enabled.Store(true)
			cancel, done := runTestSource(t, ctx, tenure)
			select {
			case <-barrier:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "replayed")
			if r := sourceResume(t, ctx, db); r.Lookup("revision").Int64() != 0 || !bytes.Equal(initial, r.Lookup("position").Document()) {
				t.Fatal("checkpoint passed an unfinished batch")
			}
			cancel()
			once.Do(func() { close(unblock) })
			<-done
			enabled.Store(false)
			cancelAgain, _ := runTestSource(t, ctx, tenure)
			defer cancelAgain()
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() > 0 })
			for _, id := range []int{1, 2, 3} {
				assertBSON(t, readOutput(t, ctx, db, id).Lookup("status"), "replayed")
			}
		})
	}
}

// checkpointBarrier pauses the first checkpoint request before it reaches the
// server. Other clients can emulate crash recovery or lost acknowledgements.
func checkpointBarrier() (*event.CommandMonitor, <-chan bson.Raw, func()) {
	reached := make(chan bson.Raw, 1)
	release := make(chan struct{})
	var once sync.Once
	var intercepted atomic.Bool
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
		name, _ := e.Command.Lookup("update").StringValueOK()
		if auto, ok := e.Command.Lookup("autocommit").BooleanOK(); name != "_mv_resume_tokens" || !ok || auto {
			return
		}
		updates, _ := e.Command.Lookup("updates").Array().Values()
		if len(updates) != 1 || updates[0].Document().Lookup("q", "revision").Type != bson.TypeInt64 || !intercepted.CompareAndSwap(false, true) {
			return
		}
		reached <- append(bson.Raw(nil), e.Command...)
		select {
		case <-release:
		case <-ctx.Done():
		}
	}}
	return monitor, reached, func() { once.Do(func() { close(release) }) }
}
func TestSourceCheckpointConditionalRecovery(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		for _, outcome := range []string{"own commit", "different revision", "new generation", "missing record"} {
			t.Run(uri+"/"+outcome, func(t *testing.T) {
				monitor, reached, release := checkpointBarrier()
				defer release()
				db, ctx := setupFixture(t, uri, monitor)
				c := boundedSourceConfig(2, 1)
				if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
					t.Fatal(err)
				}
				establishSourceBaseline(t, ctx, db)
				tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "conditional")
				cancel, done := runTestSource(t, ctx, tenure)
				defer cancel()
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "checkpointed"}}); err != nil {
					t.Fatal(err)
				}
				var command bson.Raw
				select {
				case command = <-reached:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				updates, _ := command.Lookup("updates").Array().Values()
				update, ok := updates[0].Document().Lookup("u").ArrayOK()
				if !ok {
					t.Fatalf("expected checkpoint pipeline, got %s", command)
				}
				pipeline, _ := update.Values()
				set := pipeline[0].Document().Lookup("$set").Document()
				filter := bson.D{{Key: "viewName", Value: "orders_mv"}, {Key: "collection", Value: "orders"}}
				expectedRevision := int64(1)
				switch outcome {
				case "missing record":
					if _, err := db.Collection("_mv_resume_tokens").DeleteOne(ctx, filter); err != nil {
						t.Fatal(err)
					}
				case "own commit":
					replacement := bson.D{{Key: "position", Value: set.Lookup("position", "$literal")}, {Key: "revision", Value: int64(1)}, {Key: "lastCommitId", Value: set.Lookup("lastCommitId", "$literal")}}
					if _, err := db.Collection("_mv_resume_tokens").UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: replacement}}); err != nil {
						t.Fatal(err)
					}
				case "different revision":
					expectedRevision = 8
					if _, err := db.Collection("_mv_resume_tokens").UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: "revision", Value: int64(7)}, {Key: "lastCommitId", Value: "different"}}}}); err != nil {
						t.Fatal(err)
					}
				case "new generation":
					if _, err := db.Collection("_mv_resume_tokens").UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: "resumeGeneration", Value: int64(1)}}}}); err != nil {
						t.Fatal(err)
					}
				}
				release()
				if outcome == "missing record" {
					select {
					case err := <-done:
						requireCode(t, err, mdbmv.StateMismatch)
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					n, err := db.Collection("_mv_resume_tokens").CountDocuments(ctx, filter)
					if err != nil || n != 0 {
						t.Fatalf("missing resume recreated: %d %v", n, err)
					}
					assertBSON(t, readLease(t, ctx, db).Lookup("broken"), true)
					return
				}
				awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() == expectedRevision })
				if outcome == "new generation" {
					assertBSON(t, sourceResume(t, ctx, db).Lookup("resumeGeneration"), int64(1))
				}
				assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "checkpointed")
				// A subsequent event also checks the recovered local expected revision.
				if _, err := db.Collection("orders").UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "next"}}}}); err != nil {
					t.Fatal(err)
				}
				awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() > expectedRevision })
				assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "next")
			})
		}
	}
}
func TestSourceRetriesInfrastructureBeyondOneRound(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			c := boundedSourceConfig(1, 1)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "retry")
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 7}}, bson.D{{Key: "failCommands", Value: bson.A{"aggregate"}}, {Key: "errorCode", Value: int32(50)}, {Key: "errorLabels", Value: bson.A{}}})
			cancel, _ := runTestSource(t, ctx, tenure)
			defer cancel()
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "eventually"}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() > 0 })
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "eventually")
			n, err := db.Collection("_mv_dead_letters").CountDocuments(ctx, bson.D{})
			if err != nil || n != 0 {
				t.Fatalf("infrastructure dead-lettered: %d %v", n, err)
			}
		})
	}
}
func TestSourceUncertainCheckpointCannotBeOvertaken(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			monitor, reached, release := checkpointBarrier()
			defer release()
			db, ctx := setupFixture(t, uri, monitor)
			c := boundedSourceConfig(2, 1)
			c.Options.FlushAttemptLimit = sourceInt(1)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "uncertain-checkpoint")
			cancel, done := runTestSource(t, ctx, tenure)
			defer cancel()
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "before"}}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 100}}, bson.D{{Key: "failCommands", Value: bson.A{"commitTransaction"}}, {Key: "writeConcernError", Value: bson.D{{Key: "code", Value: 64}, {Key: "errmsg", Value: "uncertain checkpoint"}}}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}})
			if _, err := db.Collection("orders").UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "after"}}}}); err != nil {
				t.Fatal(err)
			}
			release()
			select {
			case err := <-done:
				requireCode(t, err, mdbmv.LeaseLost)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			requireCode(t, tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}), mdbmv.LeaseLost)
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "before")
			assertBSON(t, sourceResume(t, ctx, db).Lookup("revision"), int64(1))
		})
	}
}

func TestSourceLaterUpdateSurvivesDetachedSnapshot(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{})
			release := make(chan struct{})
			var enabled atomic.Bool
			var intercepted atomic.Bool
			var once sync.Once
			defer once.Do(func() { close(release) })
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if !enabled.Load() || e.CommandName != "aggregate" {
					return
				}
				if _, ok := e.Command.Lookup("autocommit").BooleanOK(); !ok || !intercepted.CompareAndSwap(false, true) {
					return
				}
				close(reached)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			c := boundedSourceConfig(2, 1)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "generations")
			enabled.Store(true)
			cancel, _ := runTestSource(t, ctx, tenure)
			defer cancel()
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "first"}}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if _, err := db.Collection("orders").UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "later"}}}}); err != nil {
				t.Fatal(err)
			}
			once.Do(func() { close(release) })
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() >= 2 })
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "later")
		})
	}
}
func TestSourceNamespaceDropIsBrokenWithoutCheckpoint(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			opened := make(chan struct{}, 1)
			monitor := &event.CommandMonitor{Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
				if e.CommandName == "aggregate" {
					select {
					case opened <- struct{}{}:
					default:
					}
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			c := boundedSourceConfig(1, 1)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "ddl")
			_, done := runTestSource(t, ctx, tenure)
			select {
			case <-opened:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			requireCode(t, tenure.RunSource(ctx), mdbmv.SourceAlreadyRunning)
			if err := db.Collection("orders").Drop(ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				requireCode(t, err, mdbmv.ObservedNamespaceChanged)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			assertBSON(t, sourceResume(t, ctx, db).Lookup("revision"), int64(0))
			lease := readLease(t, ctx, db)
			assertBSON(t, lease.Lookup("broken"), true)
			assertBSON(t, lease.Lookup("brokenReason"), "ObservedNamespaceChanged")
			requireCode(t, tenure.Renew(ctx, mdbmv.LeaseSummary{}), mdbmv.BrokenView)
		})
	}
}
func TestSourceCancellationWakesFullBufferAndKeepsClientUsable(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			delivered := make(chan struct{}, 1)
			monitor := &event.CommandMonitor{Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
				if e.CommandName != "aggregate" && e.CommandName != "getMore" {
					return
				}
				for _, field := range []string{"firstBatch", "nextBatch"} {
					if a, ok := e.Reply.Lookup("cursor", field).ArrayOK(); ok {
						items, _ := a.Values()
						if len(items) > 1 {
							select {
							case delivered <- struct{}{}:
							default:
							}
						}
					}
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			c := boundedSourceConfig(1, 1)
			c.Options.DebounceMs = sourceInt(10000)
			c.Options.MaxWaitMs = sourceInt(10000)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			for _, id := range []int{1, 2, 3} {
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: id}}); err != nil {
					t.Fatal(err)
				}
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "cancel-full")
			cancel, done := runTestSource(t, ctx, tenure)
			select {
			case <-delivered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel result: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("full-buffer cancellation stalled")
			}
			assertBSON(t, sourceResume(t, ctx, db).Lookup("revision"), int64(0))
			if err := db.Client().Ping(ctx, nil); err != nil {
				t.Fatal("borrowed client is unusable:", err)
			}
		})
	}
}

func TestSourceDeliveredEventCausallyBoundsDelayedSnapshot(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			barrier := newCausalGuardBarrier()
			defer barrier.resume()
			db, ctx := setupFixture(t, uri, barrier.monitor)
			c := boundedSourceConfig(1, 1)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "event-causal")
			cancel, _ := runTestSource(t, ctx, tenure)
			defer cancel()
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "causal"}}); err != nil {
				t.Fatal(err)
			}
			var bound bson.Timestamp
			select {
			case bound = <-barrier.guarded:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			eventTime := barrier.eventTime()
			if !timestampAtLeast(bound, eventTime) {
				t.Fatalf("snapshot lower bound %v precedes delivered event %v", bound, eventTime)
			}
			assertBSON(t, sourceResume(t, ctx, db).Lookup("revision"), int64(0))
			barrier.resume()
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() == 1 })
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "causal")
		})
	}
}

func TestSourceCompatibilityFailureKeepsSpecificError(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			c := boundedSourceConfig(1, 1)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "corrupt-before-open")
			if _, err := db.Collection("_mv_resume_tokens").DeleteOne(ctx, bson.D{{Key: "viewName", Value: "orders_mv"}}); err != nil {
				t.Fatal(err)
			}
			requireCode(t, tenure.RunSource(ctx), mdbmv.StateMismatch)
		})
	}
}

func TestSourceObsoleteFailureCannotBreakReacquiredTenure(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			failed := make(chan struct{})
			opened := make(chan struct{}, 1)
			release := make(chan struct{})
			var intercepted atomic.Bool
			var once sync.Once
			defer once.Do(func() { close(release) })
			monitor := &event.CommandMonitor{Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
				if e.CommandName == "aggregate" {
					select {
					case opened <- struct{}{}:
					default:
					}
				}
			}, Failed: func(_ context.Context, e *event.CommandFailedEvent) {
				if e.CommandName == "getMore" && intercepted.CompareAndSwap(false, true) {
					close(failed)
					<-release
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			c := boundedSourceConfig(1, 1)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			writer := newTestWriter(t, db, c)
			old := acquireTestTenure(t, ctx, writer, "old-reader")
			_, done := runTestSource(t, ctx, old)
			select {
			case <-opened:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{"getMore"}}, {Key: "errorCode", Value: int32(13)}, {Key: "errorLabels", Value: bson.A{}}})
			select {
			case <-failed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := old.Release(ctx); err != nil {
				t.Fatal(err)
			}
			current := acquireTestTenure(t, ctx, writer, "new-reader")
			once.Do(func() { close(release) })
			select {
			case err := <-done:
				requireCode(t, err, mdbmv.LeaseLost)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := current.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}); err != nil {
				t.Fatal("obsolete failure revoked new tenure:", err)
			}
			lease := readLease(t, ctx, db)
			assertBSON(t, lease.Lookup("broken"), false)
			assertBSON(t, lease.Lookup("holder"), "new-reader")
		})
	}
}
func TestSourceReopenPreservesCheckpointThrottle(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			var opens atomic.Int64
			monitor := &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
				if e.CommandName != "aggregate" {
					return
				}
				a, ok := e.Command.Lookup("pipeline").ArrayOK()
				if !ok {
					return
				}
				stages, _ := a.Values()
				if len(stages) > 0 && stages[0].Document().Lookup("$changeStream").Type != 0 {
					opens.Add(1)
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			c := boundedSourceConfig(1, 1)
			c.Options.ThrottleMs = sourceInt(5000)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "reopen-throttle")
			cancel, _ := runTestSource(t, ctx, tenure)
			defer cancel()
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "first"}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() == 1 })
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{"getMore"}}, {Key: "errorCode", Value: int32(50)}, {Key: "errorLabels", Value: bson.A{}}})
			awaitSource(t, ctx, func() bool { return opens.Load() >= 2 })
			if _, err := db.Collection("orders").UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "later"}}}}); err != nil {
				t.Fatal(err)
			}
			timer := time.NewTimer(250 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			assertBSON(t, sourceResume(t, ctx, db).Lookup("revision"), int64(1))
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() == 2 })
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "later")
		})
	}
}
