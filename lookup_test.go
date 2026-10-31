package mdbmv_test

import (
	"context"
	"errors"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mdbmv"
	"testing"
	"time"
)

func TestLookupChangePropagatesAtCapacityOne(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := db.CreateCollection(ctx, "people"); err != nil {
				t.Fatal(err)
			}
			c := boundedSourceConfig(1, 1)
			c.Lookups = []mdbmv.Lookup{{Collection: "people", LocalField: "buyerId", As: "buyer", Fields: []string{"name"}}}
			setupConfig := c
			setupConfig.Options = nil
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{setupConfig}); err != nil {
				t.Fatalf("%v: %v", err, errors.Unwrap(err))
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "lookup")
			runCtx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- tenure.RunStreams(runCtx) }()
			t.Cleanup(func() {
				cancel()
				select {
				case <-done:
				case <-time.After(10 * time.Second):
					t.Error("stream tasks leaked")
				}
			})
			for i := 0; i < 3; i++ {
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: i}, {Key: "buyerId", Value: 7}}); err != nil {
					t.Fatal(err)
				}
			}
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() == 3 })
			if _, err := db.Collection("people").InsertOne(ctx, bson.D{{Key: "_id", Value: 7}, {Key: "name", Value: "Ada"}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool {
				var r bson.Raw
				err := db.Collection("_mv_resume_tokens").FindOne(ctx, bson.D{{Key: "viewName", Value: "orders_mv"}, {Key: "collection", Value: "people"}}).Decode(&r)
				return err == nil && r.Lookup("revision").Int64() == 1
			})
			for i := 0; i < 3; i++ {
				assertBSON(t, readOutput(t, ctx, db, i).Lookup("buyer", "name"), "Ada")
			}
		})
	}
}

func TestLookupUnionAndZeroMatches(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := db.CreateCollection(ctx, "people"); err != nil {
				t.Fatal(err)
			}
			c := boundedSourceConfig(1, 1)
			c.Lookups = []mdbmv.Lookup{
				{Collection: "people", LocalField: "buyerId", As: "buyer", Fields: []string{"name"}},
				{Collection: "people", LocalField: "sellerId", As: "seller", Fields: []string{"name"}},
			}
			setupConfig := c
			setupConfig.Options = nil
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{setupConfig}); err != nil {
				t.Fatalf("%v: %v", err, errors.Unwrap(err))
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "union")
			cancel, _ := runTestStreams(t, ctx, tenure)
			defer cancel()
			for _, doc := range []bson.D{
				{{Key: "_id", Value: 1}, {Key: "buyerId", Value: 7}},
				{{Key: "_id", Value: 2}, {Key: "sellerId", Value: 7}},
				{{Key: "_id", Value: 3}, {Key: "buyerId", Value: 7}, {Key: "sellerId", Value: 7}},
			} {
				if _, err := db.Collection("orders").InsertOne(ctx, doc); err != nil {
					t.Fatal(err)
				}
			}
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() == 3 })
			for _, id := range []any{nil, 99, 7} {
				if _, err := db.Collection("people").InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "name", Value: "Ada"}}); err != nil {
					t.Fatal(err)
				}
			}
			awaitSource(t, ctx, func() bool { return lookupRevision(t, ctx, db) == 3 })
			for _, pair := range []struct {
				id    int
				alias string
			}{{1, "buyer"}, {2, "seller"}, {3, "buyer"}, {3, "seller"}} {
				assertBSON(t, readOutput(t, ctx, db, pair.id).Lookup(pair.alias, "name"), "Ada")
			}
			// One match on only sellerId proves that the second alias drives enumeration.
			if _, err := db.Collection("orders").UpdateOne(ctx, bson.D{{Key: "_id", Value: 2}}, bson.D{{Key: "$set", Value: bson.D{{Key: "sellerId", Value: 8}}}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() == 4 })
			if _, err := db.Collection("people").InsertOne(ctx, bson.D{{Key: "_id", Value: 8}, {Key: "name", Value: "Grace"}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return lookupRevision(t, ctx, db) == 4 })
			assertBSON(t, readOutput(t, ctx, db, 2).Lookup("seller", "name"), "Grace")
			if _, err := db.Collection("people").DeleteOne(ctx, bson.D{{Key: "_id", Value: 7}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return lookupRevision(t, ctx, db) == 5 })
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("buyer", "name"), nil)
		})
	}
}

func runTestStreams(t *testing.T, ctx context.Context, tenure *mdbmv.Tenure) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- tenure.RunStreams(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("stream tasks leaked")
		}
	})
	return cancel, done
}
func lookupRevision(t *testing.T, ctx context.Context, db *mongo.Database) int64 {
	t.Helper()
	var r bson.Raw
	if err := db.Collection("_mv_resume_tokens").FindOne(ctx, bson.D{{Key: "viewName", Value: "orders_mv"}, {Key: "collection", Value: "people"}}).Decode(&r); err != nil {
		t.Fatal(err)
	}
	return r.Lookup("revision").Int64()
}

func TestLookupDropStopsAllStreamsWithoutCheckpoint(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := db.CreateCollection(ctx, "people"); err != nil {
				t.Fatal(err)
			}
			c := boundedSourceConfig(1, 1)
			c.Lookups = []mdbmv.Lookup{{Collection: "people", LocalField: "buyerId", As: "buyer", Fields: []string{"name"}}}
			setupConfig := c
			setupConfig.Options = nil
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{setupConfig}); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "lookup-ddl")
			_, done := runTestStreams(t, ctx, tenure)
			// A completed event proves the lookup reader is active before the drop.
			if _, err := db.Collection("people").InsertOne(ctx, bson.D{{Key: "_id", Value: 99}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return lookupRevision(t, ctx, db) == 1 })
			if err := db.Collection("people").Drop(ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				requireCode(t, err, mdbmv.ObservedNamespaceChanged)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if lookupRevision(t, ctx, db) != 1 {
				t.Fatal("drop advanced lookup checkpoint")
			}
			assertBSON(t, readLease(t, ctx, db).Lookup("broken"), true)
			if err := db.Client().Ping(ctx, nil); err != nil {
				t.Fatal("borrowed client closed:", err)
			}
		})
	}
}
