package mdbmv_test

import (
	"context"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"mdbmv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// lookupCursorBarrier intercepts only the source-ID enumeration cursor, not
// either change stream. It pauses after a first bounded block has been applied.
type lookupCursorBarrier struct {
	monitor     *event.CommandMonitor
	armed       atomic.Bool
	cursor      atomic.Int64
	intercepted atomic.Bool
	blocked     chan int64
	release     chan struct{}
	once        sync.Once
	finds       atomic.Int64
	oversized   atomic.Bool
}

func newLookupCursorBarrier() *lookupCursorBarrier {
	b := &lookupCursorBarrier{blocked: make(chan int64, 1), release: make(chan struct{})}
	b.monitor = &event.CommandMonitor{
		Started: func(ctx context.Context, e *event.CommandStartedEvent) {
			if !b.armed.Load() {
				return
			}
			if e.CommandName == "find" && e.Command.Lookup("find").StringValue() == "orders" {
				b.finds.Add(1)
				if e.Command.Lookup("batchSize").Int32() != 1 || e.Command.Lookup("readConcern", "level").StringValue() != "majority" || e.Command.Lookup("collation", "locale").StringValue() != "simple" {
					b.oversized.Store(true)
				}
			}
			if e.CommandName == "getMore" && e.Command.Lookup("getMore").Int64() == b.cursor.Load() && b.cursor.Load() != 0 && b.intercepted.CompareAndSwap(false, true) {
				b.blocked <- b.cursor.Load()
				select {
				case <-b.release:
				case <-ctx.Done():
				}
			}
		},
		Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
			if !b.armed.Load() || e.CommandName != "find" {
				return
			}
			ns, _ := e.Reply.Lookup("cursor", "ns").StringValueOK()
			if strings.HasSuffix(ns, ".orders") {
				b.cursor.Store(e.Reply.Lookup("cursor", "id").Int64())
				items, _ := e.Reply.Lookup("cursor", "firstBatch").Array().Values()
				if len(items) > 1 {
					b.oversized.Store(true)
				}
			}
		},
	}
	return b
}
func (b *lookupCursorBarrier) resume() { b.once.Do(func() { close(b.release) }) }

func TestLookupInterruptedEnumerationReplaysWithoutEarlyCheckpoint(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			b := newLookupCursorBarrier()
			defer b.resume()
			db, ctx := setupFixture(t, uri, b.monitor)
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
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "interrupted")
			cancel, done := runTestStreams(t, ctx, tenure)
			for i := 0; i < 4; i++ {
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: i}, {Key: "buyerId", Value: 7}}); err != nil {
					t.Fatal(err)
				}
			}
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() == 4 })
			b.armed.Store(true)
			if _, err := db.Collection("people").InsertOne(ctx, bson.D{{Key: "_id", Value: 7}, {Key: "name", Value: "Ada"}}); err != nil {
				t.Fatal(err)
			}
			var cursor int64
			select {
			case cursor = <-b.blocked:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if lookupRevision(t, ctx, db) != 0 {
				t.Fatal("checkpoint passed partial enumeration")
			}
			n, err := db.Collection("orders_mv").CountDocuments(ctx, bson.D{{Key: "buyer.name", Value: "Ada"}})
			if err != nil || n != 1 {
				t.Fatalf("first block not applied: count=%d err=%v", n, err)
			}
			// Invalidate the actual enumeration cursor. Its getMore fails and must cause
			// enumeration from the beginning, without treating failure as exhaustion.
			if err := db.RunCommand(ctx, bson.D{{Key: "killCursors", Value: "orders"}, {Key: "cursors", Value: bson.A{cursor}}}).Err(); err != nil {
				t.Fatal(err)
			}
			b.resume()
			awaitSource(t, ctx, func() bool { return lookupRevision(t, ctx, db) == 1 })
			if b.finds.Load() < 2 {
				t.Fatal("failed enumeration was not restarted")
			}
			if b.oversized.Load() {
				t.Fatal("enumeration query violated bounds or read contract")
			}
			for i := 0; i < 4; i++ {
				assertBSON(t, readOutput(t, ctx, db, i).Lookup("buyer", "name"), "Ada")
			}
			cancel()
			<-done
		})
	}
}

func TestLookupCrashAndConcurrentRelationChangesConverge(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			b := newLookupCursorBarrier()
			defer b.resume()
			db, ctx := setupFixture(t, uri, b.monitor)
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
			if _, err := db.Collection("people").InsertOne(ctx, bson.D{{Key: "_id", Value: 8}, {Key: "name", Value: "Grace"}}); err != nil {
				t.Fatal(err)
			}
			establishSourceBaseline(t, ctx, db)
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, c), "crash-relations")
			cancel, done := runTestStreams(t, ctx, tenure)
			for i := 0; i < 4; i++ {
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: i}, {Key: "buyerId", Value: 7}}); err != nil {
					t.Fatal(err)
				}
			}
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() == 4 })
			b.armed.Store(true)
			if _, err := db.Collection("people").InsertOne(ctx, bson.D{{Key: "_id", Value: 7}, {Key: "name", Value: "Ada"}}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-b.blocked:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if lookupRevision(t, ctx, db) != 0 {
				t.Fatal("checkpoint passed unfinished fan-out")
			}
			// A source changes out of the relation, and another changes into it while
			// the lookup enumeration is suspended. Source progress must remain possible.
			if _, err := db.Collection("orders").UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "buyerId", Value: 8}}}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() == 5 })
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 4}, {Key: "buyerId", Value: 7}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() == 6 })
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("buyer", "name"), "Grace")
			assertBSON(t, readOutput(t, ctx, db, 4).Lookup("buyer", "name"), "Ada")
			if lookupRevision(t, ctx, db) != 0 {
				t.Fatal("lookup checkpoint advanced before cursor exhaustion")
			}
			// Discard every volatile stream worker before the lookup checkpoint, then
			// restart from durable positions; already applied blocks must replay safely.
			cancel()
			<-done
			if lookupRevision(t, ctx, db) != 0 {
				t.Fatal("canceled fan-out advanced durable position")
			}
			b.armed.Store(false)
			b.resume()
			cancelAgain, _ := runTestStreams(t, ctx, tenure)
			defer cancelAgain()
			awaitSource(t, ctx, func() bool { return lookupRevision(t, ctx, db) == 1 })
			for _, id := range []int{0, 2, 3, 4} {
				assertBSON(t, readOutput(t, ctx, db, id).Lookup("buyer", "name"), "Ada")
			}
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("buyer", "name"), "Grace")
		})
	}
}
