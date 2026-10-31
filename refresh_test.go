package mdbmv_test

import (
	"context"
	"errors"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"math"
	"mdbmv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func runTestView(t *testing.T, ctx context.Context, tenure *mdbmv.Tenure) (context.CancelFunc, <-chan error) {
	t.Helper()
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- tenure.Run(runCtx); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("view task leaked")
		}
	})
	return cancel, done
}

func TestRefreshFirstStartBuildsBaselineWithoutLeadershipPolicy(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := orderConfig()[0]
			no := false
			config.Options = &mdbmv.Options{FullRefreshOnLeadership: &no}
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "initial"}}); err != nil {
				t.Fatal(err)
			}
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "refresh")
			runTestView(t, ctx, tenure)
			awaitSource(t, ctx, func() bool {
				var lease bson.Raw
				if err := db.Collection("_mv_leases").FindOne(ctx, bson.D{{Key: "_id", Value: "orders_mv"}}).Decode(&lease); err != nil {
					t.Fatal(err)
				}
				return !lease.Lookup("needsRefresh").Boolean()
			})
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "initial")
			r := sourceResume(t, ctx, db)
			assertBSON(t, r.Lookup("resumeGeneration"), int64(1))
			assertBSON(t, r.Lookup("position", "kind"), "operationTime")
		})
	}
}

func TestRefreshRejectsExternalMaterializationDuringScan(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if e.CommandName != "find" {
					return
				}
				name, _ := e.Command.Lookup("find").StringValueOK()
				if name != "orders" || e.Command.Lookup("sort", "_id").Type == 0 {
					return
				}
				select {
				case reached <- struct{}{}:
				default:
				}
				select {
				case <-release:
				case <-ctx.Done():
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			config := orderConfig()[0]
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "scan")
			runTestView(t, ctx, tenure)
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			requireCode(t, tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}), mdbmv.RefreshRequired)
			once.Do(func() { close(release) })
		})
	}
}

func refreshLease(t *testing.T, ctx context.Context, db *mongo.Database) bson.Raw {
	t.Helper()
	var lease bson.Raw
	if err := db.Collection("_mv_leases").FindOne(ctx, bson.D{{Key: "_id", Value: "orders_mv"}}).Decode(&lease); err != nil {
		t.Fatal(err)
	}
	return lease
}
func awaitRefresh(t *testing.T, ctx context.Context, db *mongo.Database) {
	t.Helper()
	awaitSource(t, ctx, func() bool { return !refreshLease(t, ctx, db).Lookup("needsRefresh").Boolean() })
}

func TestRefreshConcurrentRequestsEachComplete(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			var scans atomic.Int32
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if e.CommandName != "find" {
					return
				}
				name, _ := e.Command.Lookup("find").StringValueOK()
				if name != "orders" || e.Command.Lookup("sort", "_id").Type == 0 || scans.Add(1) != 2 {
					return
				}
				reached <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			config := orderConfig()[0]
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "refresh")
			runTestView(t, ctx, tenure)
			awaitRefresh(t, ctx, db)
			first := make(chan error, 1)
			second := make(chan error, 1)
			go func() { first <- tenure.Refresh(ctx) }()
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			go func() { second <- tenure.Refresh(ctx) }()
			select {
			case err := <-first:
				t.Fatalf("first request ended while scan was blocked: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			once.Do(func() { close(release) })
			for _, done := range []chan error{first, second} {
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			assertBSON(t, refreshLease(t, ctx, db).Lookup("refreshGeneration"), int64(3))
		})
	}
}

func TestRefreshScansAndReconcilesAcrossBSONTypes(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := orderConfig()[0]
			config.Options = &mdbmv.Options{MaxBufferSize: sourceInt(1), FlushTransactionBatchSize: sourceInt(1)}
			ids := []any{nil, int32(4), "string", bson.NewObjectID(), bson.Binary{Subtype: 0, Data: []byte{1, 2}}, bson.D{{Key: "key", Value: "value"}}, bson.DateTime(1234), bson.Timestamp{T: 2, I: 3}}
			var source []any
			for _, id := range ids {
				source = append(source, bson.D{{Key: "_id", Value: id}, {Key: "status", Value: "fresh"}})
			}
			if _, err := db.Collection("orders").InsertMany(ctx, source); err != nil {
				t.Fatal(err)
			}
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			orphans := []any{int32(-2), "orphan", bson.NewObjectID(), bson.D{{Key: "stale", Value: true}}}
			for _, id := range orphans {
				if _, err := db.Collection("orders_mv").InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "status", Value: "stale"}}); err != nil {
					t.Fatal(err)
				}
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "mixed")
			runTestView(t, ctx, tenure)
			awaitRefresh(t, ctx, db)
			for _, id := range ids {
				assertBSON(t, readOutput(t, ctx, db, id).Lookup("status"), "fresh")
			}
			n, err := db.Collection("orders_mv").CountDocuments(ctx, bson.D{})
			if err != nil {
				t.Fatal(err)
			}
			if n != int64(len(ids)) {
				t.Fatalf("reconciliation left %d outputs, want %d", n, len(ids))
			}
			// A stale explicit null identity must also be visited by reconciliation.
			if _, err := db.Collection("orders").DeleteOne(ctx, bson.D{{Key: "_id", Value: nil}}); err != nil {
				t.Fatal(err)
			}
			if err := tenure.Refresh(ctx); err != nil {
				t.Fatal(err)
			}
			if err := db.Collection("orders_mv").FindOne(ctx, bson.D{{Key: "_id", Value: nil}}).Err(); !errors.Is(err, mongo.ErrNoDocuments) {
				t.Fatalf("null orphan remains: %v", err)
			}
			assertBSON(t, refreshLease(t, ctx, db).Lookup("refreshGeneration"), int64(2))
		})
	}
}

func TestRefreshIdleBoundaryResumesAcrossTakeover(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := orderConfig()[0]
			no := false
			config.Options = &mdbmv.Options{FullRefreshOnLeadership: &no, DebounceMs: sourceInt(0), ThrottleMs: sourceInt(0)}
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			first := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "idle-first")
			cancel, done := runTestView(t, ctx, first)
			awaitRefresh(t, ctx, db)
			position := append(bson.Raw(nil), sourceResume(t, ctx, db).Lookup("position").Document()...)
			assertBSON(t, position.Lookup("kind"), "operationTime")
			cancel()
			<-done
			if err := first.Release(ctx); err != nil {
				t.Fatal(err)
			}
			// This event occurs with no reader. The durable timestamp must cover it.
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "between-tenures"}}); err != nil {
				t.Fatal(err)
			}
			second := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "idle-second")
			runTestView(t, ctx, second)
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() > 0 })
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "between-tenures")
			assertBSON(t, sourceResume(t, ctx, db).Lookup("resumeGeneration"), int64(1))
		})
	}
}

func TestRefreshLeaseLossStopsScanAndKeepsRecoveryMarker(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{}, 1)
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if e.CommandName != "find" {
					return
				}
				name, _ := e.Command.Lookup("find").StringValueOK()
				if name != "orders" || e.Command.Lookup("sort", "_id").Type == 0 {
					return
				}
				reached <- struct{}{}
				<-ctx.Done()
			}}
			db, ctx := setupFixture(t, uri, monitor)
			config := orderConfig()[0]
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "lease-loss")
			_, done := runTestView(t, ctx, tenure)
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// Lease renewal must remain available even while a scan query is paused.
			if err := tenure.Renew(ctx, mdbmv.LeaseSummary{Ready: true, ProgressExpected: true}); err != nil {
				t.Fatal(err)
			}
			assertBSON(t, refreshLease(t, ctx, db).Lookup("holderReady"), false)
			if err := tenure.Release(ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				requireCode(t, err, mdbmv.LeaseLost)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			assertBSON(t, refreshLease(t, ctx, db).Lookup("needsRefresh"), true)
			if err := db.Client().Ping(ctx, nil); err != nil {
				t.Fatal("borrowed client closed:", err)
			}
		})
	}
}

func TestRefreshCounterExhaustionFailsClosed(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		for _, counter := range []string{"refreshGeneration", "resumeGeneration"} {
			t.Run(uri+"/"+counter, func(t *testing.T) {
				db, ctx := setupFixture(t, uri, nil)
				config := orderConfig()[0]
				if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
					t.Fatal(err)
				}
				collection := "_mv_leases"
				filter := bson.D{{Key: "_id", Value: "orders_mv"}}
				if counter == "resumeGeneration" {
					collection = "_mv_resume_tokens"
					filter = bson.D{{Key: "viewName", Value: "orders_mv"}, {Key: "collection", Value: "orders"}}
				}
				if _, err := db.Collection(collection).UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: counter, Value: int64(math.MaxInt64)}}}}); err != nil {
					t.Fatal(err)
				}
				tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "overflow")
				requireCode(t, tenure.Run(ctx), mdbmv.BrokenView)
				assertBSON(t, refreshLease(t, ctx, db).Lookup("brokenReason"), "CounterExhausted")
				assertBSON(t, refreshLease(t, ctx, db).Lookup("needsRefresh"), true)
			})
		}
	}
}

func TestRefreshCanceledWaiterReportsFailureAndRunFinishesRebuild(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			var scans atomic.Int32
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if e.CommandName != "find" {
					return
				}
				name, _ := e.Command.Lookup("find").StringValueOK()
				if name != "orders" || e.Command.Lookup("sort", "_id").Type == 0 || scans.Add(1) != 2 {
					return
				}
				reached <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			config := orderConfig()[0]
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "waiter")
			runTestView(t, ctx, tenure)
			awaitRefresh(t, ctx, db)
			callCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- tenure.Refresh(callCtx) }()
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			cancel()
			select {
			case err := <-result:
				requireCode(t, err, mdbmv.RefreshFailed)
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("lost cancellation cause: %v", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			once.Do(func() { close(release) })
			awaitRefresh(t, ctx, db)
			assertBSON(t, refreshLease(t, ctx, db).Lookup("refreshGeneration"), int64(2))
		})
	}
}

func TestRefreshDefaultTakeoverRebuildsCompletedBaseline(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := orderConfig()[0]
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			first := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "first")
			cancel, done := runTestView(t, ctx, first)
			awaitRefresh(t, ctx, db)
			cancel()
			<-done
			if err := first.Release(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("orders_mv").InsertOne(ctx, bson.D{{Key: "_id", Value: "stale"}}); err != nil {
				t.Fatal(err)
			}
			second := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "second")
			runTestView(t, ctx, second)
			awaitSource(t, ctx, func() bool {
				l := refreshLease(t, ctx, db)
				return l.Lookup("refreshGeneration").Int64() == 2 && !l.Lookup("needsRefresh").Boolean()
			})
			if err := db.Collection("orders_mv").FindOne(ctx, bson.D{{Key: "_id", Value: "stale"}}).Err(); !errors.Is(err, mongo.ErrNoDocuments) {
				t.Fatalf("takeover did not reconcile stale output: %v", err)
			}
		})
	}
}

func TestRefreshObservedDDLBreaksDuringScan(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		for _, name := range []string{"orders", "people"} {
			t.Run(uri+"/"+name, func(t *testing.T) {
				reached := make(chan struct{}, 1)
				monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
					if e.CommandName != "find" {
						return
					}
					collection, _ := e.Command.Lookup("find").StringValueOK()
					if collection != "orders" || e.Command.Lookup("sort", "_id").Type == 0 {
						return
					}
					reached <- struct{}{}
					<-ctx.Done()
				}}
				db, ctx := setupFixture(t, uri, monitor)
				if err := db.CreateCollection(ctx, "people"); err != nil {
					t.Fatal(err)
				}
				config := orderConfig()[0]
				config.Lookups = []mdbmv.Lookup{{Collection: "people", LocalField: "buyerId", As: "buyer", Fields: []string{"name"}}}
				if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
					t.Fatal(err)
				}
				tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "ddl")
				_, done := runTestView(t, ctx, tenure)
				select {
				case <-reached:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if err := db.Collection(name).Drop(ctx); err != nil {
					t.Fatal(err)
				}
				select {
				case err := <-done:
					requireCode(t, err, mdbmv.ObservedNamespaceChanged)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				lease := refreshLease(t, ctx, db)
				assertBSON(t, lease.Lookup("broken"), true)
				assertBSON(t, lease.Lookup("needsRefresh"), true)
				assertBSON(t, sourceResume(t, ctx, db).Lookup("revision"), int64(0))
			})
		}
	}
}
