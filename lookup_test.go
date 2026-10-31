package mdbmv_test

import (
	"context"
	"go.mongodb.org/mongo-driver/v2/bson"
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
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{c}); err != nil {
				t.Fatal(err)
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
