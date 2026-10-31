package mdbmv_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mdbmv"
)

func oversizedConfig(t *testing.T, ctx context.Context, db *mongo.Database) mdbmv.Config {
	t.Helper()
	if err := db.CreateCollection(ctx, "customers"); err != nil {
		t.Fatal(err)
	}
	c := orderConfig()[0]
	c.Source.Fields = []string{"status", "customerId"}
	c.Lookups = []mdbmv.Lookup{{Collection: "customers", LocalField: "customerId", As: "customer", Fields: []string{"name"}}}
	if _, err := db.Collection("customers").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "name", Value: strings.Repeat("x", 9<<20)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection("orders").InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: strings.Repeat("s", 9<<20)}, {Key: "customerId", Value: 1}},
		bson.D{{Key: "_id", Value: 2}, {Key: "status", Value: "healthy"}},
	}); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestDeadLetterOversizedProjectionIsolatedFromHealthyBatch(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			c := oversizedConfig(t, ctx, db)
			setupConfig := c
			setupConfig.Options = nil
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{setupConfig}); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("orders_mv").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "previous"}}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "oversize")
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, 1), rawID(t, 2)}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "previous")
			assertBSON(t, readOutput(t, ctx, db, 2).Lookup("status"), "healthy")
			var dead bson.Raw
			if err := db.Collection("_mv_dead_letters").FindOne(ctx, bson.D{}).Decode(&dead); err != nil {
				t.Fatal(err)
			}
			assertBSON(t, dead.Lookup("sourceId"), 1)
			assertBSON(t, dead.Lookup("errorClass"), "ProjectionTooLarge")
			assertBSON(t, dead.Lookup("attempts"), int64(1))
			assertBSON(t, dead.Lookup("resolved"), false)
			if dead.Lookup("firstFailureAt").Type != bson.TypeDateTime || dead.Lookup("message").Type != bson.TypeNull {
				t.Fatal("unsafe/incomplete dead letter", dead)
			}
		})
	}
}

func TestDeadLetterStreamPrefixesAndCrossStreamResolution(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			c := oversizedConfig(t, ctx, db)
			c.Options = &mdbmv.Options{DebounceMs: sourceInt(0), ThrottleMs: sourceInt(0), RetryMinMs: sourceInt(1), RetryMaxMs: sourceInt(10)}
			setupConfig := c
			setupConfig.Options = nil
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{setupConfig}); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "streams")
			runTestStreams(t, ctx, tenure)
			if _, err := db.Collection("orders").UpdateMany(ctx, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "changed", Value: true}}}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() > 0 })
			var dead bson.Raw
			if err := db.Collection("_mv_dead_letters").FindOne(ctx, bson.D{{Key: "collection", Value: "orders"}}).Decode(&dead); err != nil {
				t.Fatal("checkpoint preceded dead letter:", err)
			}
			assertBSON(t, dead.Lookup("resolved"), false)
			// A lookup event fails the same source identity under a distinct origin.
			if _, err := db.Collection("customers").UpdateOne(ctx, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "changed", Value: true}}}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return deadLetterCount(t, ctx, db, bson.D{{Key: "resolved", Value: false}}) == 2 })
			// Only the lookup changes: successful fan-out resolves both originating streams.
			if _, err := db.Collection("customers").UpdateOne(ctx, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "fixed"}}}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return deadLetterCount(t, ctx, db, bson.D{{Key: "resolved", Value: true}}) == 2 })
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("customer", "name"), "fixed")
		})
	}
}

func deadLetterCount(t *testing.T, ctx context.Context, db *mongo.Database, filter bson.D) int64 {
	t.Helper()
	n, err := db.Collection("_mv_dead_letters").CountDocuments(ctx, filter)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDeadLetterRefreshCompletesAndRetriesFailedIDs(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			c := oversizedConfig(t, ctx, db)
			c.Options = &mdbmv.Options{RetryMinMs: sourceInt(1), RetryMaxMs: sourceInt(10)}
			setupConfig := c
			setupConfig.Options = nil
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{setupConfig}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "refresh-poison")
			runTestView(t, ctx, tenure)
			wait, stop := context.WithTimeout(ctx, 8*time.Second)
			defer stop()
			awaitRefresh(t, wait, db)
			if deadLetterCount(t, ctx, db, bson.D{{Key: "resolved", Value: false}}) != 1 {
				t.Fatal("refresh omitted failed identity")
			}
			assertBSON(t, readOutput(t, ctx, db, 2).Lookup("status"), "healthy")
			if _, err := db.Collection("customers").UpdateOne(ctx, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "repaired"}}}}); err != nil {
				t.Fatal(err)
			}
			if err := tenure.Refresh(ctx); err != nil {
				t.Fatal(err)
			}
			if deadLetterCount(t, ctx, db, bson.D{{Key: "resolved", Value: true}}) != 1 {
				t.Fatal("refresh did not resolve prior failure")
			}
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("customer", "name"), "repaired")
		})
	}
}

func TestDeadLetterUnknownEpisodesMatchBSONFixturesAndReplayDoesNotInflate(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			c := boundedSourceConfig(4, 1)
			c.Options.PoisonRetries = sourceInt(3)
			setupConfig := c
			setupConfig.Options = nil
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{setupConfig}); err != nil {
				t.Fatalf("%v: %v", err, errors.Unwrap(err))
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "episodes")
			oid, _ := bson.ObjectIDFromHex("000000000000000000000001")
			fixtures := []struct {
				id      any
				episode string
			}{
				{oid, "415734d5f36db385e74054d72a5fc327eabcfbf6a1efe20d3bb8e5c498d7c1c6"},
				{int32(1), "711854b7fdbd49e439a7306497f3b2ab05c253183a68b3558dbd87151ab72322"},
				{int64(1), "d12b9391b26bafc75ae13c62822d2f510f2db22580745ff66030d71b8624e522"},
				{"1", "4785d2c623a4e355140005617ffb8eac9c0b1f6e460bd31154aad0e2cf55b4b2"},
				{nil, "777ca3d5f72de447ce8ed93735e0a55de58f9de81938705a7a65da53abdba84f"},
			}
			for _, f := range fixtures {
				var original bson.Raw
				for replay := 0; replay < 2; replay++ {
					configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 3}}, bson.D{{Key: "failCommands", Value: bson.A{"aggregate"}}, {Key: "errorCode", Value: int32(17124)}, {Key: "errorLabels", Value: bson.A{}}})
					if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, f.id)}, bson.Timestamp{}); err != nil {
						t.Fatal(err)
					}
					var dead bson.Raw
					if err := db.Collection("_mv_dead_letters").FindOne(ctx, bson.D{{Key: "failureEpisode", Value: f.episode}}).Decode(&dead); err != nil {
						t.Fatal("episode fixture:", f.episode, err)
					}
					assertBSON(t, dead.Lookup("attempts"), int64(3))
					assertBSON(t, dead.Lookup("sourceId"), f.id)
					assertBSON(t, dead.Lookup("errorClass"), "UnknownDocument")
					if replay == 1 {
						assertBSON(t, dead.Lookup("_id"), original.Lookup("_id"))
						assertBSON(t, dead.Lookup("firstFailureAt"), original.Lookup("firstFailureAt"))
					}
					original = dead
				}
			}
			if deadLetterCount(t, ctx, db, bson.D{}) != 5 {
				t.Fatal("replay duplicated episodes")
			}
			// Database-equivalent numeric IDs resolve together, while string "1" does not.
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, int64(1))}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			if deadLetterCount(t, ctx, db, bson.D{{Key: "resolved", Value: true}}) != 2 {
				t.Fatal("numeric deletion did not resolve both BSON episodes")
			}
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 3}}, bson.D{{Key: "failCommands", Value: bson.A{"aggregate"}}, {Key: "errorCode", Value: int32(17124)}, {Key: "errorLabels", Value: bson.A{}}})
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, int32(1))}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			if deadLetterCount(t, ctx, db, bson.D{{Key: "resolved", Value: true}}) != 1 {
				t.Fatal("failed replay did not reopen its episode")
			}
		})
	}
}

func TestDeadLetterLabelsAndUnattributedFailuresNeverPoison(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		for _, fault := range []struct {
			name, command string
			code          int32
			labels        bson.A
			success       bool
		}{
			{"transaction label", "aggregate", 17124, bson.A{"TransientTransactionError"}, true},
			{"unknown commit label", "aggregate", 17124, bson.A{"UnknownTransactionCommitResult"}, false},
			{"unknown server code", "aggregate", 8, bson.A{}, false},
			{"internal value error", "update", 17124, bson.A{}, false},
		} {
			t.Run(uri+fault.name, func(t *testing.T) {
				db, ctx := setupFixture(t, uri, nil)
				c := boundedSourceConfig(1, 1)
				c.Options.PoisonRetries = sourceInt(1)
				setupConfig := c
				setupConfig.Options = nil
				if err := mdbmv.Setup(ctx, db, []mdbmv.Config{setupConfig}); err != nil {
					t.Fatal(err)
				}
				tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "classification")
				configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{fault.command}}, {Key: "errorCode", Value: fault.code}, {Key: "errorLabels", Value: fault.labels}})
				err := tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{})
				if (err == nil) != fault.success {
					t.Fatalf("unexpected handling: %v", err)
				}
				if deadLetterCount(t, ctx, db, bson.D{}) != 0 {
					t.Fatal("unattributed error poisoned a source ID")
				}
			})
		}
	}
}

func TestDeadLetterPersistenceFailureKeepsPrefixUncommitted(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			observed := make(chan struct{}, 1)
			monitor := &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
				if name, _ := e.Command.Lookup("update").StringValueOK(); name == "_mv_dead_letters" {
					select {
					case observed <- struct{}{}:
					default:
					}
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			c := oversizedConfig(t, ctx, db)
			c.Options = &mdbmv.Options{DebounceMs: sourceInt(0), ThrottleMs: sourceInt(0), RetryMinMs: sourceInt(1), RetryMaxMs: sourceInt(10)}
			setupConfig := c
			setupConfig.Options = nil
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{setupConfig}); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "deadletter-failure")
			// Skip the materialization guard and the separate dead-letter guard, then
			// fail the dead-letter write and later retries until the operator restores DB.
			configureWriterFailure(t, ctx, db, bson.D{{Key: "skip", Value: 2}}, bson.D{{Key: "failCommands", Value: bson.A{"update"}}, {Key: "errorCode", Value: int32(50)}, {Key: "errorLabels", Value: bson.A{}}})
			runTestStreams(t, ctx, tenure)
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 3}, {Key: "status", Value: strings.Repeat("s", 9<<20)}, {Key: "customerId", Value: 1}}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-observed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			time.Sleep(80 * time.Millisecond)
			assertBSON(t, sourceResume(t, ctx, db).Lookup("revision"), int64(0))
			if deadLetterCount(t, ctx, db, bson.D{}) != 0 {
				t.Fatal("failed dead-letter transaction committed")
			}
			if err := db.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err(); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() > 0 })
			if deadLetterCount(t, ctx, db, bson.D{{Key: "sourceId", Value: 3}, {Key: "resolved", Value: false}}) != 1 {
				t.Fatal("prefix advanced before durable dead letter")
			}
		})
	}
}

func TestDeadLetterInternalCorruptionBreaksAndSurvivesRestart(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		for _, code := range []int32{11000, 22, 10334} {
			t.Run(fmt.Sprintf("%s/code=%d", uri, code), func(t *testing.T) {
				db, ctx := setupFixture(t, uri, nil)
				c := orderConfig()[0]
				c.Options = &mdbmv.Options{DebounceMs: sourceInt(0), ThrottleMs: sourceInt(0), RetryMinMs: sourceInt(1), RetryMaxMs: sourceInt(10)}
				if err := mdbmv.Setup(ctx, db, []mdbmv.Config{c}); err != nil {
					t.Fatal(err)
				}
				establishSourceBaseline(t, ctx, db)
				writer := newTestWriter(t, db, c)
				tenure := acquireTestTenure(t, ctx, writer, "internal-failure")
				fault := bson.D{{Key: "failCommands", Value: bson.A{"update"}}, {Key: "errorCode", Value: code}, {Key: "errorLabels", Value: bson.A{}}}
				if code == 11000 {
					fault = append(fault, bson.E{Key: "errorExtraInfo", Value: bson.D{{Key: "keyPattern", Value: bson.D{{Key: "_id", Value: 1}}}, {Key: "keyValue", Value: bson.D{{Key: "_id", Value: 1}}}}})
				}
				configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, fault)
				_, done := runTestStreams(t, ctx, tenure)
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "uncommitted"}}); err != nil {
					t.Fatal(err)
				}
				select {
				case err := <-done:
					requireCode(t, err, mdbmv.StateMismatch)
				case <-time.After(4 * time.Second):
					t.Fatal("corruption was retried as infrastructure")
				}
				lease := readLease(t, ctx, db)
				assertBSON(t, lease.Lookup("broken"), true)
				assertBSON(t, lease.Lookup("brokenReason"), "StateMismatch")
				assertBSON(t, lease.Lookup("needsRefresh"), true)
				assertBSON(t, lease.Lookup("holderReady"), false)
				assertBSON(t, sourceResume(t, ctx, db).Lookup("revision"), int64(0))
				if deadLetterCount(t, ctx, db, bson.D{}) != 0 {
					t.Fatal("internal corruption dead-lettered")
				}
				_, err := writer.Acquire(ctx, "same-process")
				requireCode(t, err, mdbmv.BrokenView)
				_, err = newTestWriter(t, db, c).Acquire(ctx, "new-process")
				requireCode(t, err, mdbmv.BrokenView)
			})
		}
	}
}

func TestDeadLetterDDLRequiresExplicitRepairAndFullBaseline(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		for _, ddl := range []struct{ collection, op string }{{"orders", "drop"}, {"orders", "rename"}, {"customers", "drop"}, {"customers", "rename"}} {
			t.Run(uri+ddl.collection+ddl.op, func(t *testing.T) {
				db, ctx := setupFixture(t, uri, nil)
				c := orderConfig()[0]
				if err := db.CreateCollection(ctx, "customers"); err != nil {
					t.Fatal(err)
				}
				c.Lookups = []mdbmv.Lookup{{Collection: "customers", LocalField: "customerId", As: "customer", Fields: []string{"name"}}}
				if err := mdbmv.Setup(ctx, db, []mdbmv.Config{c}); err != nil {
					t.Fatal(err)
				}
				writer := newTestWriter(t, db, c)
				tenure := acquireTestTenure(t, ctx, writer, "before-ddl")
				_, done := runTestView(t, ctx, tenure)
				awaitRefresh(t, ctx, db)
				before := sourceResume(t, ctx, db)
				if ddl.op == "drop" {
					if err := db.Collection(ddl.collection).Drop(ctx); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := db.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "renameCollection", Value: db.Name() + "." + ddl.collection}, {Key: "to", Value: db.Name() + ".renamed"}}).Err(); err != nil {
						t.Fatal(err)
					}
				}
				select {
				case err := <-done:
					requireCode(t, err, mdbmv.ObservedNamespaceChanged)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				assertBSON(t, readLease(t, ctx, db).Lookup("broken"), true)
				assertBSON(t, sourceResume(t, ctx, db).Lookup("revision"), before.Lookup("revision"))
				if err := db.CreateCollection(ctx, ddl.collection); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 7}, {Key: "status", Value: "recovered"}}); err != nil {
					t.Fatal(err)
				}
				repair := mdbmv.RepairOptions{ExpectedFence: tenure.Fence()}
				// A replacement namespace requires an explicit UUID migration decision.
				requireCode(t, mdbmv.Repair(ctx, db, c, repair), mdbmv.StateMismatch)
				repair.RebindInputs = true
				repair.ExpectedFence++
				requireCode(t, mdbmv.Repair(ctx, db, c, repair), mdbmv.StateMismatch)
				repair.ExpectedFence = tenure.Fence()
				if err := mdbmv.Repair(ctx, db, c, repair); err != nil {
					t.Fatal(err)
				}
				lease := readLease(t, ctx, db)
				assertBSON(t, lease.Lookup("broken"), false)
				assertBSON(t, lease.Lookup("needsRefresh"), true)
				assertBSON(t, lease.Lookup("fence"), tenure.Fence()+1)
				assertBSON(t, sourceResume(t, ctx, db).Lookup("position", "kind"), "uninitialized")
				assertBSON(t, sourceResume(t, ctx, db).Lookup("resumeGeneration"), before.Lookup("resumeGeneration").Int64()+1)
				// The process that observed the safety failure retains its local failure.
				_, err := writer.Acquire(ctx, "same-process")
				requireCode(t, err, mdbmv.BrokenView)
				next := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "after-maintenance")
				runTestView(t, ctx, next)
				awaitRefresh(t, ctx, db)
				assertBSON(t, readOutput(t, ctx, db, 7).Lookup("status"), "recovered")
			})
		}
	}
}

func TestDeadLetterInfrastructureDoesNotResetSingletonPoisonCount(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			var db *mongo.Database
			var armed atomic.Bool
			var calls atomic.Int32
			injectionErrors := make(chan error, 4)
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if !armed.Load() || e.CommandName != "aggregate" {
					return
				}
				n := calls.Add(1)
				if n > 4 {
					return
				}
				code := int32(17124)
				if n == 2 {
					code = 50
				}
				faultCtx, done := context.WithTimeout(context.Background(), 5*time.Second)
				defer done()
				injectionErrors <- db.Client().Database("admin").RunCommand(faultCtx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.D{{Key: "times", Value: 1}}}, {Key: "data", Value: bson.D{{Key: "failCommands", Value: bson.A{"aggregate"}}, {Key: "errorCode", Value: code}, {Key: "errorLabels", Value: bson.A{}}}}}).Err()
			}}
			var ctx context.Context
			db, ctx = setupFixture(t, uri, monitor)
			c := orderConfig()[0]
			c.Options = &mdbmv.Options{PoisonRetries: sourceInt(3), RetryMinMs: sourceInt(1), RetryMaxMs: sourceInt(5)}
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{c}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "poison-infrastructure")
			// Register cleanup before fault injection in command callbacks.
			configureWriterFailure(t, ctx, db, "off", bson.D{})
			armed.Store(true)
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}); err == nil {
				t.Fatalf("expected infrastructure interruption; projection calls=%d, first injection=%v", calls.Load(), <-injectionErrors)
			}
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			for range 4 {
				if err := <-injectionErrors; err != nil {
					t.Fatal(err)
				}
			}
			var dead bson.Raw
			if err := db.Collection("_mv_dead_letters").FindOne(ctx, bson.D{}).Decode(&dead); err != nil {
				t.Fatal("infrastructure reset poison counter", err)
			}
			assertBSON(t, dead.Lookup("attempts"), int64(3))
			if calls.Load() != 4 {
				t.Fatal("infrastructure counted as poison or reset progress", calls.Load())
			}
		})
	}
}
