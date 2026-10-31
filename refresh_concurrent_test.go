package mdbmv_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mdbmv"
)

func TestRefreshFullStagingAllowsScanAndFiniteCatchup(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		for _, blockedCollection := range []string{"orders", "orders_mv"} {
			t.Run(uri+"/"+blockedCollection, func(t *testing.T) {
				reached := make(chan struct{}, 1)
				release := make(chan struct{})
				var once sync.Once
				defer once.Do(func() { close(release) })
				var delivered atomic.Int32
				var opens atomic.Int32
				monitor := &event.CommandMonitor{
					Started: func(ctx context.Context, e *event.CommandStartedEvent) {
						if e.CommandName == "aggregate" {
							p, _ := e.Command.Lookup("pipeline").ArrayOK()
							stages, _ := p.Values()
							if len(stages) > 0 && stages[0].Document().Lookup("$changeStream").Type != 0 {
								opens.Add(1)
							}
						}
						if e.CommandName != "find" {
							return
						}
						name, _ := e.Command.Lookup("find").StringValueOK()
						if name != blockedCollection || e.Command.Lookup("sort", "_id").Type == 0 {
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
					},
					Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
						if e.CommandName != "aggregate" && e.CommandName != "getMore" {
							return
						}
						for _, field := range []string{"firstBatch", "nextBatch"} {
							a, ok := e.Reply.Lookup("cursor", field).ArrayOK()
							if !ok {
								continue
							}
							items, _ := a.Values()
							for _, item := range items {
								if item.Document().Lookup("operationType").Type != 0 {
									delivered.Add(1)
								}
							}
						}
					},
				}
				db, ctx := setupFixture(t, uri, monitor)
				if err := db.CreateCollection(ctx, "people"); err != nil {
					t.Fatal(err)
				}
				config := orderConfig()[0]
				config.Lookups = []mdbmv.Lookup{{Collection: "people", LocalField: "buyerId", As: "buyer", Fields: []string{"name"}}}
				delay := int64(10000)
				if blockedCollection == "orders_mv" {
					delay = 0
				}
				config.Options = &mdbmv.Options{MaxBufferSize: sourceInt(1), MaxInFlightEvents: sourceInt(1), StreamBatchSize: sourceInt(1), FlushTransactionBatchSize: sourceInt(1), DebounceMs: &delay, ThrottleMs: &delay}
				if _, err := db.Collection("orders").InsertMany(ctx, []any{bson.D{{Key: "_id", Value: 1}, {Key: "buyerId", Value: 7}, {Key: "status", Value: "old"}}, bson.D{{Key: "_id", Value: 2}, {Key: "buyerId", Value: 7}}}); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Collection("people").InsertOne(ctx, bson.D{{Key: "_id", Value: 7}, {Key: "name", Value: "old"}}); err != nil {
					t.Fatal(err)
				}
				if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
					t.Fatal(err)
				}
				tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "bounded-refresh")
				runTestView(t, ctx, tenure)
				select {
				case <-reached:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				// Updates and an insertion behind the completed source scan, where applicable.
				if _, err := db.Collection("orders").UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "latest"}}}}); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Collection("people").UpdateOne(ctx, bson.D{{Key: "_id", Value: 7}}, bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "latest"}}}}); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 0}, {Key: "buyerId", Value: 7}, {Key: "status", Value: "behind-scan"}}); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Collection("orders").DeleteOne(ctx, bson.D{{Key: "_id", Value: 2}}); err != nil {
					t.Fatal(err)
				}
				awaitSource(t, ctx, func() bool { return delivered.Load() >= 2 })
				time.Sleep(100 * time.Millisecond)
				if n := delivered.Load(); n != 2 {
					t.Fatalf("full staging prefetched %d events, bound is one per stream", n)
				}
				assertBSON(t, sourceResume(t, ctx, db).Lookup("revision"), int64(0))
				if blockedCollection == "orders_mv" {
					assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "old")
				}
				writerCtx, stopWrites := context.WithCancel(ctx)
				writesDone := make(chan struct{})
				go func() {
					defer close(writesDone)
					for writerCtx.Err() == nil {
						_, err := db.Collection("orders").UpdateOne(writerCtx, bson.D{{Key: "_id", Value: 99}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "n", Value: 1}}}}, options.UpdateOne().SetUpsert(true))
						if err != nil {
							return
						}
					}
				}()
				defer func() { stopWrites(); <-writesDone }()
				once.Do(func() { close(release) })
				// This must finish while writes continue, bypassing the 10s scheduling delay.
				finishCtx, finishCancel := context.WithTimeout(ctx, 5*time.Second)
				defer finishCancel()
				awaitRefresh(t, finishCtx, db)
				if n := opens.Load(); n != 2 {
					t.Fatalf("refresh reopened cursors at completion: %d opens", n)
				}
				assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "latest")
				assertBSON(t, readOutput(t, ctx, db, 1).Lookup("buyer", "name"), "latest")
				// Events delivered after the finite cut stay on these same cursors.
				// The zero-delay reconciliation case covers an insertion behind the scan.
				if blockedCollection == "orders_mv" {
					awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() >= 3 })
				}
				assertBSON(t, readOutput(t, ctx, db, 0).Lookup("status"), "behind-scan")
				if err := db.Collection("orders_mv").FindOne(ctx, bson.D{{Key: "_id", Value: 2}}).Err(); err == nil {
					t.Fatal("deleted source survived reconciliation")
				}
			})
		}
	}
}
