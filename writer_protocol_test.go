package mdbmv_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mdbmv"
)

func TestWriterExpiredLeaseCannotStartTransaction(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, orderConfig()[0]), "expired")
			expireLease(t, ctx, db)
			requireCode(t, tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}), mdbmv.LeaseLost)
			lease := readLease(t, ctx, db)
			assertBSON(t, lease.Lookup("guardSeq"), int64(0))
			if count, err := db.Collection("orders_mv").CountDocuments(ctx, bson.D{}); err != nil || count != 0 {
				t.Fatalf("expired writer mutated output: %d, %v", count, err)
			}
		})
	}
}

func timestampAtLeast(got, want bson.Timestamp) bool {
	return got.T > want.T || got.T == want.T && got.I >= want.I
}
func wireTimestamp(t *testing.T, v bson.RawValue) bson.Timestamp {
	t.Helper()
	sec, inc, ok := v.TimestampOK()
	if !ok {
		t.Fatalf("expected operation timestamp, got %v", v)
	}
	return bson.Timestamp{T: sec, I: inc}
}
func TestWriterTransfersCausalChainAcrossSessions(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			var mu sync.Mutex
			var starts, commits []bson.Raw
			var acquisition bson.Raw
			monitor := &event.CommandMonitor{
				Started: func(_ context.Context, e *event.CommandStartedEvent) {
					start, _ := e.Command.Lookup("startTransaction").BooleanOK()
					if e.CommandName == "update" && start {
						mu.Lock()
						starts = append(starts, append(bson.Raw(nil), e.Command...))
						mu.Unlock()
					}
				},
				Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
					mu.Lock()
					defer mu.Unlock()
					if e.CommandName == "commitTransaction" {
						commits = append(commits, append(bson.Raw(nil), e.Reply...))
					}
					if e.CommandName == "findAndModify" {
						acquisition = append(bson.Raw(nil), e.Reply...)
					}
				},
			}
			db, ctx := setupFixture(t, uri, monitor)
			if err := db.CreateCollection(ctx, "customers"); err != nil {
				t.Fatal(err)
			}
			config := orderConfig()[0]
			config.Lookups = []mdbmv.Lookup{{Collection: "customers", LocalField: "customerId", As: "customer", Fields: []string{"name"}}}
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "causal")
			s, err := db.Client().StartSession(options.Session().SetCausalConsistency(true))
			if err != nil {
				t.Fatal(err)
			}
			defer s.EndSession(ctx)
			sc := mongo.NewSessionContext(ctx, s)
			if _, err := db.Collection("orders").InsertOne(sc, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "first"}, {Key: "customerId", Value: 7}}); err != nil {
				t.Fatal(err)
			}
			required := *s.OperationTime()
			mu.Lock()
			starts = nil
			commits = nil
			acquired := append(bson.Raw(nil), acquisition...)
			mu.Unlock()
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, required); err != nil {
				t.Fatal(err)
			}
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "first")
			if _, err := db.Collection("customers").InsertOne(sc, bson.D{{Key: "_id", Value: 7}, {Key: "name", Value: "Ada"}}); err != nil {
				t.Fatal(err)
			}
			lookupTime := *s.OperationTime()
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, lookupTime); err != nil {
				t.Fatal(err)
			}
			// A lower event bound cannot regress the per-view chain on a new session.
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("customer", "name"), "Ada")
			mu.Lock()
			defer mu.Unlock()
			if len(starts) != 3 || len(commits) != 3 {
				t.Fatalf("transaction counts %d/%d", len(starts), len(commits))
			}
			acquisitionTime := wireTimestamp(t, acquired.Lookup("operationTime"))
			bounds := []bson.Timestamp{required, lookupTime, wireTimestamp(t, commits[1].Lookup("operationTime"))}
			for i, start := range starts {
				got := wireTimestamp(t, start.Lookup("readConcern", "afterClusterTime"))
				if !timestampAtLeast(got, bounds[i]) || !timestampAtLeast(got, acquisitionTime) {
					t.Fatalf("transaction %d read before lower bound: %v vs %v", i, got, bounds[i])
				}
				if i > 0 && !timestampAtLeast(got, wireTimestamp(t, commits[i-1].Lookup("operationTime"))) {
					t.Fatal("previous materialization missing from causal chain")
				}
				assertBSON(t, start.Lookup("readConcern", "level"), "snapshot")
				// Advancing the view chain must survive ending the prior session, even if
				// the driver's server-session pool reuses the same logical session ID.
			}
		})
	}
}

func TestWriterCounterExhaustionFailsClosed(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			for _, counter := range []string{"fence", "guardSeq"} {
				t.Run(counter, func(t *testing.T) {
					db, ctx := setupFixture(t, uri, nil)
					if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
						t.Fatal(err)
					}
					w := newTestWriter(t, db, orderConfig()[0])
					var tenure *mdbmv.Tenure
					if counter == "guardSeq" {
						tenure = acquireTestTenure(t, ctx, w, "counter")
					}
					if _, err := db.Collection("_mv_leases").UpdateOne(ctx, bson.D{{Key: "_id", Value: "orders_mv"}}, bson.D{{Key: "$set", Value: bson.D{{Key: counter, Value: int64(math.MaxInt64)}}}}); err != nil {
						t.Fatal(err)
					}
					var err error
					if counter == "fence" {
						_, err = w.Acquire(ctx, "counter")
					} else {
						err = tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{})
					}
					requireCode(t, err, mdbmv.BrokenView)
					lease := readLease(t, ctx, db)
					assertBSON(t, lease.Lookup(counter), int64(math.MaxInt64))
					assertBSON(t, lease.Lookup("broken"), true)
					assertBSON(t, lease.Lookup("brokenReason"), "CounterExhausted")
				})
			}
		})
	}
}

func TestWriterDelayedGuardCannotWriteAfterTakeover(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var armed atomic.Bool
			monitor := &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
				start, _ := e.Command.Lookup("startTransaction").BooleanOK()
				if e.CommandName == "update" && start && armed.CompareAndSwap(true, false) {
					close(entered)
					<-release
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "current"}}); err != nil {
				t.Fatal(err)
			}
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			old := acquireTestTenure(t, ctx, newTestWriter(t, db, orderConfig()[0]), "old")
			successor := newTestWriter(t, db, orderConfig()[0])
			finished := make(chan error, 1)
			armed.Store(true)
			go func() { finished <- old.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}) }()
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("old guard did not reach barrier")
			}
			expireLease(t, ctx, db)
			next := acquireTestTenure(t, ctx, successor, "new")
			if err := next.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			committed := readLease(t, ctx, db)
			unblock()
			select {
			case err := <-finished:
				requireCode(t, err, mdbmv.LeaseLost)
			case <-ctx.Done():
				t.Fatal("old work did not stop")
			}
			after := readLease(t, ctx, db)
			assertBSON(t, after.Lookup("fence"), next.Fence())
			assertBSON(t, after.Lookup("holder"), "new")
			if !bytes.Equal(after, committed) {
				t.Fatal("old callback mutated newer tenure")
			}
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "current")
		})
	}
}

func configureWriterFailure(t *testing.T, ctx context.Context, db *mongo.Database, mode any, data bson.D) {
	t.Helper()
	admin := db.Client().Database("admin")
	if err := admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: mode}, {Key: "data", Value: data}}).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := admin.RunCommand(cleanup, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err(); err != nil {
			t.Error(err)
		}
	})
}

func TestWriterRollsBackOutputAndDeadLetterResolutionTogether(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "new"}}); err != nil {
				t.Fatal(err)
			}
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, orderConfig()[0]), "rollback")
			for i, origin := range []string{"orders", "customers"} {
				if _, err := db.Collection("_mv_dead_letters").InsertOne(ctx, bson.D{{Key: "viewName", Value: "orders_mv"}, {Key: "collection", Value: origin}, {Key: "failureEpisode", Value: fmt.Sprint(i)}, {Key: "sourceId", Value: int64(1)}, {Key: "resolved", Value: false}}); err != nil {
					t.Fatal(err)
				}
			}
			configureWriterFailure(t, ctx, db, bson.D{{Key: "skip", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{"update"}}, {Key: "errorCode", Value: int32(50)}, {Key: "errorLabels", Value: bson.A{}}})
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}); err == nil {
				t.Fatal("expected injected resolution failure")
			}
			if count, err := db.Collection("orders_mv").CountDocuments(ctx, bson.D{}); err != nil || count != 0 {
				t.Fatalf("partial output: %d/%v", count, err)
			}
			assertBSON(t, readLease(t, ctx, db).Lookup("guardSeq"), int64(0))
			if count, err := db.Collection("_mv_dead_letters").CountDocuments(ctx, bson.D{{Key: "resolved", Value: false}}); err != nil || count != 2 {
				t.Fatalf("partial resolution: %d/%v", count, err)
			}
			if err := db.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err(); err != nil {
				t.Fatal(err)
			}
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, float64(1))}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			if count, err := db.Collection("_mv_dead_letters").CountDocuments(ctx, bson.D{{Key: "resolved", Value: true}, {Key: "resolvedAt", Value: bson.D{{Key: "$type", Value: "date"}}}}); err != nil || count != 2 {
				t.Fatalf("unresolved equivalent IDs: %d/%v", count, err)
			}
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "new")
		})
	}
}

func TestWriterGuardWriteConflictsWithAcquisition(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var armed atomic.Bool
			monitor := &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
				if e.CommandName == "aggregate" && armed.CompareAndSwap(true, false) {
					close(entered)
					<-release
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "guarded"}}); err != nil {
				t.Fatal(err)
			}
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			old := acquireTestTenure(t, ctx, newTestWriter(t, db, orderConfig()[0]), "guarded")
			successor := newTestWriter(t, db, orderConfig()[0])
			// Short expiry is a test-only database mutation, not a production TTL option.
			if _, err := db.Collection("_mv_leases").UpdateOne(ctx, bson.D{{Key: "_id", Value: "orders_mv"}}, mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "expiresAt", Value: bson.D{{Key: "$add", Value: bson.A{"$$NOW", 1000}}}}}}}}); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			armed.Store(true)
			go func() { done <- old.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}) }()
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("guard did not execute")
			}
			timer := time.NewTimer(1100 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			contenderCtx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
			next, err := successor.Acquire(contenderCtx, "contender")
			cancel()
			if err == nil || next != nil {
				t.Fatal("acquisition bypassed an active guarded transaction")
			}
			unblock()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal("admitted transaction should finish before takeover", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			next = acquireTestTenure(t, ctx, successor, "contender")
			if next.Fence() != old.Fence()+1 {
				t.Fatal("takeover fence did not advance")
			}
			requireCode(t, old.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}), mdbmv.LeaseLost)
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "guarded")
		})
	}
}

func TestWriterReducesBatchWhenServerLimitRejectsTransaction(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			for _, id := range []int{1, 2} {
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "status", Value: "applied"}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, orderConfig()[0]), "batch")
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{"aggregate"}}, {Key: "errorCode", Value: int32(10334)}, {Key: "errorLabels", Value: bson.A{}}})
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, 1), rawID(t, 2)}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			if count, err := db.Collection("orders_mv").CountDocuments(ctx, bson.D{}); err != nil || count != 2 {
				t.Fatalf("batch incomplete: %d/%v", count, err)
			}
			assertBSON(t, readLease(t, ctx, db).Lookup("guardSeq"), int64(2))
		})
	}
}

func TestWriterUncertainCommitRevokesTenure(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			one := int64(1)
			config := orderConfig()[0]
			config.Options = &mdbmv.Options{FlushAttemptLimit: &one}
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "uncertain")
			// Execute the real commit but replace its acknowledgement with uncertainty.
			// Configuring the actual fault once also registers bounded fixture cleanup.
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 100}}, bson.D{{Key: "failCommands", Value: bson.A{"commitTransaction"}}, {Key: "writeConcernError", Value: bson.D{{Key: "code", Value: 64}, {Key: "errmsg", Value: "injected uncertain acknowledgement"}}}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}})
			err := tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{})
			requireCode(t, err, mdbmv.LeaseLost)
			requireCode(t, tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}), mdbmv.LeaseLost)
			requireCode(t, tenure.Renew(ctx, mdbmv.LeaseSummary{}), mdbmv.LeaseLost)
			assertBSON(t, readLease(t, ctx, db).Lookup("guardSeq"), int64(1))
		})
	}
}

func TestWriterRenewalFailureRevokesTenure(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, orderConfig()[0]), "renew-failure")
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{"update"}}, {Key: "errorCode", Value: int32(2)}, {Key: "errorLabels", Value: bson.A{}}})
			requireCode(t, tenure.Renew(ctx, mdbmv.LeaseSummary{}), mdbmv.LeaseLost)
			requireCode(t, tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}), mdbmv.LeaseLost)
		})
	}
}

func TestWriterRechecksCompatibilityWithoutModifyingActiveHolder(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			active := acquireTestTenure(t, ctx, newTestWriter(t, db, orderConfig()[0]), "active")
			before := readLease(t, ctx, db)
			changed := orderConfig()[0]
			changed.Source.Fields = []string{"other"}
			_, err := newTestWriter(t, db, changed).Acquire(ctx, "incompatible")
			requireCode(t, err, mdbmv.ConfigMismatch)
			if got := readLease(t, ctx, db); !bytes.Equal(before, got) {
				t.Fatal("incompatible contender changed active holder")
			}
			if err := active.Renew(ctx, mdbmv.LeaseSummary{}); err != nil {
				t.Fatal(err)
			}
			before = readLease(t, ctx, db)
			if err := db.Collection("orders").Drop(ctx); err != nil {
				t.Fatal(err)
			}
			if err := db.CreateCollection(ctx, "orders"); err != nil {
				t.Fatal(err)
			}
			_, err = newTestWriter(t, db, orderConfig()[0]).Acquire(ctx, "changed-input")
			requireCode(t, err, mdbmv.StateMismatch)
			if got := readLease(t, ctx, db); !bytes.Equal(before, got) {
				t.Fatal("UUID mismatch changed active holder")
			}
		})
	}
}

func TestWriterDetectedUUIDMismatchStopsExistingTenure(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			for _, persistFailure := range []bool{false, true} {
				t.Run(fmt.Sprintf("persistenceFailure=%v", persistFailure), func(t *testing.T) {
					db, ctx := setupFixture(t, uri, nil)
					if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
						t.Fatal(err)
					}
					writer := newTestWriter(t, db, orderConfig()[0])
					tenure := acquireTestTenure(t, ctx, writer, "same-writer")
					if err := db.Collection("orders").Drop(ctx); err != nil {
						t.Fatal(err)
					}
					if err := db.CreateCollection(ctx, "orders"); err != nil {
						t.Fatal(err)
					}
					if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "replacement"}}); err != nil {
						t.Fatal(err)
					}
					if persistFailure {
						configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{"update"}}, {Key: "errorCode", Value: 2}, {Key: "errorLabels", Value: bson.A{}}})
					}
					_, err := writer.Acquire(ctx, "same-writer")
					requireCode(t, err, mdbmv.StateMismatch)
					if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}); err == nil {
						t.Fatal("known UUID mismatch allowed output mutation")
					}
					assertBSON(t, readLease(t, ctx, db).Lookup("broken"), !persistFailure)
					requireCode(t, tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}), mdbmv.BrokenView)
					_, err = writer.Acquire(ctx, "same-writer")
					requireCode(t, err, mdbmv.BrokenView)
					if count, err := db.Collection("orders_mv").CountDocuments(ctx, bson.D{}); err != nil || count != 0 {
						t.Fatalf("replacement namespace materialized: %d/%v", count, err)
					}
				})
			}
		})
	}
}
