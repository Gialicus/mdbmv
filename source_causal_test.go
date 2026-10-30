package mdbmv_test

import (
	"context"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"mdbmv"
)

// This opt-in test pauses only one of the repository's two dedicated shards.
// Source, lease and output remain on the database primary; lookup data lives on
// the paused shard. Never point these fixture tests at shared deployments.
func TestSourcePausedShardCannotCompleteCausalPrefix(t *testing.T) {
	if os.Getenv("MDBMV_TEST_CAUSAL_LAG") != "1" {
		t.Skip("set MDBMV_TEST_CAUSAL_LAG=1 with the dedicated two-shard Docker fixture")
	}
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			guarded := make(chan bson.Timestamp, 1)
			release := make(chan struct{})
			failed := make(chan struct{}, 1)
			var mu sync.Mutex
			var delivered bson.Timestamp
			var intercepted, paused atomic.Bool
			var once sync.Once
			defer once.Do(func() { close(release) })
			monitor := &event.CommandMonitor{
				Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
					if e.CommandName != "aggregate" && e.CommandName != "getMore" {
						return
					}
					for _, field := range []string{"firstBatch", "nextBatch"} {
						if a, ok := e.Reply.Lookup("cursor", field).ArrayOK(); ok {
							items, _ := a.Values()
							for _, item := range items {
								doc, ok := item.DocumentOK()
								if !ok {
									continue
								}
								if _, ok := doc.Lookup("operationType").StringValueOK(); !ok {
									continue
								}
								sec, inc, ok := doc.Lookup("clusterTime").TimestampOK()
								if ok {
									mu.Lock()
									delivered = bson.Timestamp{T: sec, I: inc}
									mu.Unlock()
								}
							}
						}
					}
				},
				Started: func(ctx context.Context, e *event.CommandStartedEvent) {
					if e.CommandName != "update" {
						return
					}
					if start, _ := e.Command.Lookup("startTransaction").BooleanOK(); !start {
						return
					}
					mu.Lock()
					bound := delivered
					mu.Unlock()
					if bound == (bson.Timestamp{}) || !intercepted.CompareAndSwap(false, true) {
						return
					}
					sec, inc, _ := e.Command.Lookup("readConcern", "afterClusterTime").TimestampOK()
					guarded <- bson.Timestamp{T: sec, I: inc}
					select {
					case <-release:
					case <-ctx.Done():
					}
				},
				Failed: func(_ context.Context, e *event.CommandFailedEvent) {
					if paused.Load() && e.CommandName == "aggregate" {
						select {
						case failed <- struct{}{}:
						default:
						}
					}
				},
			}
			db, ctx := setupFixture(t, uri, monitor)
			var hello bson.Raw
			if err := db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
				t.Fatal(err)
			}
			if msg, _ := hello.Lookup("msg").StringValueOK(); msg != "isdbgrid" {
				t.Skip("physical shard lag requires mongos")
			}
			var database bson.Raw
			if err := db.Client().Database("config").Collection("databases").FindOne(ctx, bson.D{{Key: "_id", Value: db.Name()}}).Decode(&database); err != nil {
				t.Fatal(err)
			}
			target, container := "lag", "mdbmv-ticket02-lagshard"
			if database.Lookup("primary").StringValue() == "lag" {
				target, container = "shard", "mdbmv-ticket02-shard"
			}
			admin := db.Client().Database("admin")
			if err := db.CreateCollection(ctx, "customers"); err != nil {
				t.Fatal(err)
			}
			if err := admin.RunCommand(ctx, bson.D{{Key: "shardCollection", Value: db.Name() + ".customers"}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}}).Err(); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("customers").InsertOne(ctx, bson.D{{Key: "_id", Value: 7}, {Key: "name", Value: "causal lookup"}}); err != nil {
				t.Fatal(err)
			}
			if err := admin.RunCommand(ctx, bson.D{{Key: "moveChunk", Value: db.Name() + ".customers"}, {Key: "find", Value: bson.D{{Key: "_id", Value: 7}}}, {Key: "to", Value: target}, {Key: "_waitForDelete", Value: true}}).Err(); err != nil {
				t.Fatal(err)
			}
			c := boundedSourceConfig(1, 1)
			c.Options.OperationTimeoutMs = sourceInt(1000)
			c.Options.RetryMaxMs = sourceInt(50)
			c.Lookups = []mdbmv.Lookup{{Collection: "customers", LocalField: "customerId", As: "customer", Fields: []string{"name"}}}
			setupConfig := c
			setupConfig.Options = nil
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{setupConfig}); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "physical-causal")
			cancel, done := runTestSource(t, ctx, tenure)
			defer cancel()
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "causal"}, {Key: "customerId", Value: 7}}); err != nil {
				t.Fatal(err)
			}
			var lowerBound bson.Timestamp
			select {
			case lowerBound = <-guarded:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			mu.Lock()
			eventTime := delivered
			mu.Unlock()
			if !timestampAtLeast(lowerBound, eventTime) {
				t.Fatalf("snapshot %v predates delivered event %v", lowerBound, eventTime)
			}
			var unpause sync.Once
			resume := func() {
				unpause.Do(func() {
					cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					if out, err := exec.CommandContext(cleanup, "docker", "unpause", container).CombinedOutput(); err != nil {
						t.Errorf("unpause %s: %v %s", container, err, out)
					}
				})
			}
			t.Cleanup(resume)
			if out, err := exec.CommandContext(ctx, "docker", "pause", container).CombinedOutput(); err != nil {
				t.Fatalf("pause %s: %v %s", container, err, out)
			}
			paused.Store(true)
			once.Do(func() { close(release) })
			select {
			case <-failed:
			case err := <-done:
				t.Fatalf("source stopped during shard lag: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			assertBSON(t, sourceResume(t, ctx, db).Lookup("revision"), int64(0))
			n, err := db.Collection("orders_mv").CountDocuments(ctx, bson.D{})
			if err != nil || n != 0 {
				t.Fatalf("causal work completed while lookup shard paused: %d %v", n, err)
			}
			paused.Store(false)
			resume()
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() > 0 })
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("customer", "name"), "causal lookup")
		})
	}
}
