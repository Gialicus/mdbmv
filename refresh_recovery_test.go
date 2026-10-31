package mdbmv_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mdbmv"
)

// Interrupt after a real acknowledged phase/batch commit. The next tenure
// loses all volatile state; durable phases are restart signals, not scan cursors.
func refreshCommitBarrier(target string) (*event.CommandMonitor, <-chan struct{}) {
	reached := make(chan struct{}, 1)
	var transactionTarget atomic.Bool
	var intercepted atomic.Bool
	monitor := &event.CommandMonitor{
		Started: func(_ context.Context, e *event.CommandStartedEvent) {
			if intercepted.Load() {
				return
			}
			if e.CommandName == "aggregate" && target == "batch" {
				pipeline, ok := e.Command.Lookup("pipeline").ArrayOK()
				if !ok {
					return
				}
				stages, _ := pipeline.Values()
				if len(stages) > 0 && stages[0].Document().Lookup("$match", "_id").Type != 0 {
					transactionTarget.Store(true)
				}
			}
			if e.CommandName != "update" {
				return
			}
			updates, ok := e.Command.Lookup("updates").ArrayOK()
			if !ok {
				return
			}
			items, _ := updates.Values()
			for _, item := range items {
				pipeline, ok := item.Document().Lookup("u").ArrayOK()
				if !ok {
					continue
				}
				stages, _ := pipeline.Values()
				for _, stage := range stages {
					set := stage.Document().Lookup("$set")
					if set.Type != bson.TypeEmbeddedDocument {
						continue
					}
					phase, _ := set.Document().Lookup("refresh.phase", "$literal").StringValueOK()
					if p, ok := set.Document().Lookup("refresh", "$literal", "phase").StringValueOK(); ok {
						phase = p
					}
					if phase == target {
						transactionTarget.Store(true)
					}
				}
			}
		},
		Succeeded: func(ctx context.Context, e *event.CommandSucceededEvent) {
			if e.CommandName != "commitTransaction" || !transactionTarget.Load() || !intercepted.CompareAndSwap(false, true) {
				return
			}
			reached <- struct{}{}
			<-ctx.Done()
		},
	}
	return monitor, reached
}

func TestRefreshInterruptedPhasesRestartWholeBaseline(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		for _, phase := range []string{"preparing", "scanning", "batch", "reconciling", "catchingUp", "none"} {
			t.Run(uri+"/"+phase, func(t *testing.T) {
				monitor, reached := refreshCommitBarrier(phase)
				db, ctx := setupFixture(t, uri, monitor)
				config := orderConfig()[0]
				no := false
				config.Options = &mdbmv.Options{FullRefreshOnLeadership: &no, MaxBufferSize: sourceInt(1), FlushTransactionBatchSize: sourceInt(1)}
				if _, err := db.Collection("orders").InsertMany(ctx, []any{bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "first"}}, bson.D{{Key: "_id", Value: 2}, {Key: "status", Value: "second"}}}); err != nil {
					t.Fatal(err)
				}
				setupConfig := config
				setupConfig.Options = nil
				if err := mdbmv.Setup(ctx, db, []mdbmv.Config{setupConfig}); err != nil {
					t.Fatalf("%v: %v", err, errors.Unwrap(err))
				}
				first := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "interrupted")
				cancel, done := runTestView(t, ctx, first)
				select {
				case <-reached:
				case <-ctx.Done():
					t.Fatal("did not reach durable phase", ctx.Err())
				}
				cancel()
				<-done
				lease := refreshLease(t, ctx, db)
				expectedPhase := phase
				if phase == "batch" {
					expectedPhase = "scanning"
				}
				assertBSON(t, lease.Lookup("refresh", "phase"), expectedPhase)
				if err := first.Release(ctx); err != nil {
					t.Fatal(err)
				}
				second := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "takeover")
				// Acquisition itself preserves the marker and all resume generations.
				assertBSON(t, refreshLease(t, ctx, db).Lookup("refresh", "phase"), expectedPhase)
				runTestView(t, ctx, second)
				awaitRefresh(t, ctx, db)
				expectedGeneration := int64(2)
				if phase == "none" {
					expectedGeneration = 1
				}
				assertBSON(t, refreshLease(t, ctx, db).Lookup("refreshGeneration"), expectedGeneration)
				assertBSON(t, sourceResume(t, ctx, db).Lookup("resumeGeneration"), expectedGeneration)
				assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "first")
				assertBSON(t, readOutput(t, ctx, db, 2).Lookup("status"), "second")
			})
		}
	}
}

func TestRefreshRetriesInfrastructureBeforeFailingCall(t *testing.T) {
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
			config.Options = &mdbmv.Options{FlushAttemptLimit: sourceInt(2), RetryMinMs: sourceInt(1), RetryMaxMs: sourceInt(5)}
			setupConfig := config
			setupConfig.Options = nil
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{setupConfig}); err != nil {
				t.Fatalf("%v: %v", err, errors.Unwrap(err))
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "retry-refresh")
			runTestView(t, ctx, tenure)
			awaitRefresh(t, ctx, db)
			result := make(chan error, 1)
			go func() { result <- tenure.Refresh(ctx) }()
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{"find"}}, {Key: "errorCode", Value: int32(50)}, {Key: "errorLabels", Value: bson.A{}}})
			once.Do(func() { close(release) })
			select {
			case err := <-result:
				if err != nil {
					t.Fatalf("one infrastructure failure exhausted a two-attempt round: %v", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			assertBSON(t, refreshLease(t, ctx, db).Lookup("refreshGeneration"), int64(3))
		})
	}
}

func TestRefreshExhaustedCallSchedulesAutomaticAttempt(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := orderConfig()[0]
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			config.Options = &mdbmv.Options{FlushAttemptLimit: sourceInt(1), RetryMinMs: sourceInt(1), RetryMaxMs: sourceInt(100)}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "automatic-retry")
			_, done := runTestView(t, ctx, tenure)
			awaitRefresh(t, ctx, db)
			configureWriterFailure(t, ctx, db, "alwaysOn", bson.D{{Key: "failCommands", Value: bson.A{"find"}}, {Key: "errorCode", Value: int32(50)}, {Key: "errorLabels", Value: bson.A{}}})
			requireCode(t, tenure.Refresh(ctx), mdbmv.RefreshFailed)
			select {
			case err := <-done:
				t.Fatalf("Run stopped after an infrastructure retry round: %v", err)
			default:
			}
			if err := db.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err(); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool {
				lease := refreshLease(t, ctx, db)
				return lease.Lookup("refreshGeneration").Int64() >= 2 && !lease.Lookup("needsRefresh").Boolean()
			})
		})
	}
}

func TestRefreshHistoryLossRestartsAllStreamGenerations(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		for _, when := range []string{"opening-source", "opening-lookup", "active"} {
			t.Run(uri+"/"+when, func(t *testing.T) {
				var db *mongo.Database
				var injected atomic.Bool
				injectedError := make(chan error, 1)
				monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
					if when == "active" || e.CommandName != "aggregate" {
						return
					}
					name, _ := e.Command.Lookup("aggregate").StringValueOK()
					target := "orders"
					if when == "opening-lookup" {
						target = "people"
					}
					pipeline, _ := e.Command.Lookup("pipeline").ArrayOK()
					stages, _ := pipeline.Values()
					if name != target || len(stages) == 0 || stages[0].Document().Lookup("$changeStream").Type == 0 || !injected.CompareAndSwap(false, true) {
						return
					}
					err := db.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.D{{Key: "times", Value: 1}}}, {Key: "data", Value: bson.D{{Key: "failCommands", Value: bson.A{"aggregate"}}, {Key: "errorCode", Value: int32(286)}, {Key: "errorLabels", Value: bson.A{}}}}}).Err()
					injectedError <- err
				}}
				var ctx context.Context
				db, ctx = setupFixture(t, uri, monitor)
				if err := db.CreateCollection(ctx, "people"); err != nil {
					t.Fatal(err)
				}
				config := orderConfig()[0]
				config.Lookups = []mdbmv.Lookup{{Collection: "people", LocalField: "buyerId", As: "buyer", Fields: []string{"name"}}}
				if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
					t.Fatal(err)
				}
				config.Options = &mdbmv.Options{RetryMinMs: sourceInt(1), RetryMaxMs: sourceInt(10), DebounceMs: sourceInt(0), ThrottleMs: sourceInt(0)}
				tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "history")
				runTestView(t, ctx, tenure)
				if when == "active" {
					awaitRefresh(t, ctx, db)
					configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{"getMore"}}, {Key: "errorCode", Value: int32(286)}, {Key: "errorLabels", Value: bson.A{}}})
				} else {
					select {
					case err := <-injectedError:
						if err != nil {
							t.Fatal(err)
						}
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
				awaitSource(t, ctx, func() bool {
					lease := refreshLease(t, ctx, db)
					return lease.Lookup("refreshGeneration").Int64() == 2 && !lease.Lookup("needsRefresh").Boolean()
				})
				for _, name := range []string{"orders", "people"} {
					var r bson.Raw
					if err := db.Collection("_mv_resume_tokens").FindOne(ctx, bson.D{{Key: "viewName", Value: "orders_mv"}, {Key: "collection", Value: name}}).Decode(&r); err != nil {
						t.Fatal(err)
					}
					assertBSON(t, r.Lookup("resumeGeneration"), int64(2))
				}
				// The replacement streams continue from the new boundary, without a gap.
				if _, err := db.Collection("people").InsertOne(ctx, bson.D{{Key: "_id", Value: 7}, {Key: "name", Value: "Ada"}}); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "buyerId", Value: 7}, {Key: "status", Value: "after-history-loss"}}); err != nil {
					t.Fatal(err)
				}
				awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() > 0 })
				assertBSON(t, readOutput(t, ctx, db, 1).Lookup("buyer", "name"), "Ada")
			})
		}
	}
}

func TestRefreshCatchupFailureUsesRefreshRetryBudget(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			var scans atomic.Int32
			var catching, armed, delivered atomic.Bool
			injected := make(chan error, 1)
			var db *mongo.Database
			monitor := &event.CommandMonitor{
				Started: func(ctx context.Context, e *event.CommandStartedEvent) {
					if e.CommandName == "update" {
						a, _ := e.Command.Lookup("updates").ArrayOK()
						items, _ := a.Values()
						for _, item := range items {
							p, ok := item.Document().Lookup("u").ArrayOK()
							if !ok {
								continue
							}
							stages, _ := p.Values()
							for _, s := range stages {
								phase, _ := s.Document().Lookup("$set", "refresh.phase", "$literal").StringValueOK()
								if phase == "catchingUp" {
									catching.Store(true)
								}
							}
						}
					}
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
				},
				Succeeded: func(ctx context.Context, e *event.CommandSucceededEvent) {
					if e.CommandName == "aggregate" || e.CommandName == "getMore" {
						for _, field := range []string{"firstBatch", "nextBatch"} {
							a, ok := e.Reply.Lookup("cursor", field).ArrayOK()
							if !ok {
								continue
							}
							items, _ := a.Values()
							for _, i := range items {
								if i.Document().Lookup("operationType").Type != 0 {
									delivered.Store(true)
								}
							}
						}
					}
					if e.CommandName != "commitTransaction" || !catching.Swap(false) || !armed.CompareAndSwap(true, false) {
						return
					}
					injectionCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					injected <- db.Client().Database("admin").RunCommand(injectionCtx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.D{{Key: "times", Value: 1}}}, {Key: "data", Value: bson.D{{Key: "failCommands", Value: bson.A{"aggregate"}}, {Key: "errorCode", Value: int32(50)}, {Key: "errorLabels", Value: bson.A{}}}}}).Err()
				},
			}
			var ctx context.Context
			db, ctx = setupFixture(t, uri, monitor)
			config := orderConfig()[0]
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			config.Options = &mdbmv.Options{FlushAttemptLimit: sourceInt(1), RetryMinMs: sourceInt(1), RetryMaxMs: sourceInt(10)}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "catchup-failure")
			runTestView(t, ctx, tenure)
			awaitRefresh(t, ctx, db)
			armed.Store(true)
			result := make(chan error, 1)
			go func() { result <- tenure.Refresh(ctx) }()
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "staged"}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return delivered.Load() })
			once.Do(func() { close(release) })
			select {
			case err := <-injected:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case err := <-result:
				requireCode(t, err, mdbmv.RefreshFailed)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			awaitSource(t, ctx, func() bool {
				l := refreshLease(t, ctx, db)
				return l.Lookup("refreshGeneration").Int64() >= 3 && !l.Lookup("needsRefresh").Boolean()
			})
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "staged")
		})
	}
}
