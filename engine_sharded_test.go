package mdbmv_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mdbmv"
)

func TestEngineShardedInputsConvergeAcrossLeadership(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			barrier := newCausalGuardBarrier()
			defer barrier.resume()
			var transactionalJoins, majorityCommits atomic.Int64
			guardStarted := barrier.monitor.Started
			barrier.monitor.Started = func(ctx context.Context, e *event.CommandStartedEvent) {
				guardStarted(ctx, e)
				if e.CommandName == "commitTransaction" {
					if w, _ := e.Command.Lookup("writeConcern", "w").StringValueOK(); w == "majority" {
						majorityCommits.Add(1)
					}
				}
				if auto, present := e.Command.Lookup("autocommit").BooleanOK(); e.CommandName == "aggregate" && present && !auto {
					if pipeline, ok := e.Command.Lookup("pipeline").ArrayOK(); ok {
						stages, _ := pipeline.Values()
						for _, stage := range stages {
							if doc, ok := stage.DocumentOK(); ok && doc.Lookup("$lookup").Type != 0 {
								transactionalJoins.Add(1)
							}
						}
					}
				}
			}
			db, ctx := setupFixture(t, uri, barrier.monitor)
			var hello bson.Raw
			if err := db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
				t.Fatal(err)
			}
			if msg, _ := hello.Lookup("msg").StringValueOK(); msg != "isdbgrid" {
				t.Skip("sharded Engine inputs require mongos")
			}
			if err := db.CreateCollection(ctx, "customers"); err != nil {
				t.Fatal(err)
			}
			var metadata bson.Raw
			if err := db.Client().Database("config").Collection("databases").FindOne(ctx, bson.D{{Key: "_id", Value: db.Name()}}).Decode(&metadata); err != nil {
				t.Fatal(err)
			}
			sourceShard := metadata.Lookup("primary").StringValue()
			lookupShard := "lag"
			if sourceShard == lookupShard {
				lookupShard = "shard"
			}
			admin := db.Client().Database("admin")
			for _, target := range []struct {
				collection, shard string
				id                int
			}{{"orders", sourceShard, 1}, {"customers", lookupShard, 7}} {
				ns := db.Name() + "." + target.collection
				if err := admin.RunCommand(ctx, bson.D{{Key: "shardCollection", Value: ns}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}}).Err(); err != nil {
					t.Fatal(err)
				}
				if err := admin.RunCommand(ctx, bson.D{{Key: "moveChunk", Value: ns}, {Key: "find", Value: bson.D{{Key: "_id", Value: target.id}}}, {Key: "to", Value: target.shard}, {Key: "_waitForDelete", Value: true}}).Err(); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db.Collection("customers").InsertMany(ctx, []any{
				bson.D{{Key: "_id", Value: 7}, {Key: "name", Value: "Ada"}},
				bson.D{{Key: "_id", Value: 8}, {Key: "name", Value: "Grace"}},
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("orders").InsertMany(ctx, []any{
				bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "baseline"}, {Key: "customerId", Value: 7}},
				bson.D{{Key: "_id", Value: 2}, {Key: "status", Value: "baseline"}, {Key: "customerId", Value: 7}},
			}); err != nil {
				t.Fatal(err)
			}
			for _, target := range []struct {
				collection string
				id         int64
			}{{"orders", 1}, {"customers", 7}} {
				if _, err := db.Collection(target.collection).InsertOne(ctx, bson.D{{Key: "_id", Value: target.id}}); !mongo.IsDuplicateKeyError(err) {
					t.Fatalf("ranged _id uniqueness failed for %s: %v", target.collection, err)
				}
			}
			config := engineConfig()
			resume := false
			config.Options.FullRefreshOnLeadership = &resume
			config.Lookups = []mdbmv.Lookup{{Collection: "customers", LocalField: "customerId", As: "customer", Fields: []string{"name"}}}
			var first, second mdbmv.Engine
			cleanupEngine(t, &first)
			cleanupEngine(t, &second)
			if err := first.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return first.Health().Ready })
			if err := second.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return second.Health().Ready })
			if first.Health().Views[0].Role != "leader" || second.Health().Views[0].Role != "standby" {
				t.Fatal("two contenders did not establish leader/standby")
			}
			requireCode(t, second.RefreshFullView(ctx, "orders_mv"), mdbmv.NotLeader)
			fence := *first.Health().Views[0].Fence
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("customer", "name"), "Ada")
			if _, err := db.Collection("customers").UpdateOne(ctx, bson.D{{Key: "_id", Value: 7}}, bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "fresh"}}}}); err != nil {
				t.Fatal(err)
			}
			select {
			case bound := <-barrier.guarded:
				if !timestampAtLeast(bound, barrier.eventTime()) {
					t.Fatal("transaction predates sharded lookup event")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			barrier.resume()
			awaitSource(t, ctx, func() bool {
				var out bson.Raw
				if err := db.Collection("orders_mv").FindOne(ctx, bson.D{{Key: "_id", Value: 2}}).Decode(&out); err != nil {
					return false
				}
				name, _ := out.Lookup("customer", "name").StringValueOK()
				return name == "fresh"
			})
			if err := first.Stop(ctx, &mdbmv.StopOptions{Timeout: 5 * time.Second}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool {
				h := second.Health()
				return h.Ready && h.Views[0].Role == "leader" && h.Views[0].Fence != nil && *h.Views[0].Fence > fence
			})
			requireCode(t, first.RefreshFullView(ctx, "orders_mv"), mdbmv.NotLeader)
			if _, err := db.Collection("orders").UpdateOne(ctx, bson.D{{Key: "_id", Value: 2}}, bson.D{{Key: "$set", Value: bson.D{{Key: "customerId", Value: 8}, {Key: "status", Value: "after-takeover"}}}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool {
				var out bson.Raw
				if err := db.Collection("orders_mv").FindOne(ctx, bson.D{{Key: "_id", Value: 2}}).Decode(&out); err != nil {
					return false
				}
				name, _ := out.Lookup("customer", "name").StringValueOK()
				status, _ := out.Lookup("status").StringValueOK()
				return name == "Grace" && status == "after-takeover" && second.Health().Ready
			})
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("customer", "name"), "fresh")
			if transactionalJoins.Load() == 0 || majorityCommits.Load() == 0 {
				t.Fatal("no transactional lookup / majority commit observed through mongos")
			}
			if n, err := db.Collection("_mv_dead_letters").CountDocuments(ctx, bson.D{}); err != nil || n != 0 {
				t.Fatalf("sharded workload produced dead letters: %d %v", n, err)
			}
			if err := second.Stop(ctx, &mdbmv.StopOptions{Timeout: 5 * time.Second}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
