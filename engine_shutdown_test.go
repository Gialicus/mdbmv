package mdbmv_test

import (
	"context"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"mdbmv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestEngineReleaseFailureReportsCleanupFailureAndKeepsClient(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := engineConfig()
			var engine mdbmv.Engine
			cleanupEngine(t, &engine)
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			// A non-retryable failure on release leaves the old lease for natural expiry.
			configureWriterFailure(t, ctx, db, "alwaysOn", bson.D{{Key: "failCommands", Value: bson.A{"update"}}, {Key: "errorCode", Value: int32(2)}, {Key: "errorLabels", Value: bson.A{}}})
			err := engine.Stop(ctx, &mdbmv.StopOptions{Force: true})
			requireCode(t, err, mdbmv.ShutdownCleanupFailed)
			h := engine.Health()
			if h.Live || h.Ready || h.LastStopError == nil || *h.LastStopError != mdbmv.ShutdownCleanupFailed {
				t.Fatalf("cleanup failure snapshot: %+v", h)
			}
			if err := engine.Stop(ctx, nil); err != nil {
				t.Fatal(err)
			}
			if err := db.Client().Ping(ctx, nil); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestEngineDrainFailureWinsOverReleaseFailure(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{}, 1)
			var block atomic.Bool
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if !block.Load() || e.CommandName != "find" {
					return
				}
				name, _ := e.Command.Lookup("find").StringValueOK()
				if name == "orders" && e.Command.Lookup("sort", "_id").Type != 0 {
					select {
					case reached <- struct{}{}:
					default:
					}
					<-ctx.Done()
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			config := engineConfig()
			var engine mdbmv.Engine
			cleanupEngine(t, &engine)
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			block.Store(true)
			refresh := make(chan error, 1)
			go func() { refresh <- engine.RefreshFullView(ctx, "orders_mv") }()
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			configureWriterFailure(t, ctx, db, "alwaysOn", bson.D{{Key: "failCommands", Value: bson.A{"update"}}, {Key: "errorCode", Value: int32(2)}, {Key: "errorLabels", Value: bson.A{}}})
			before := time.Now()
			err := engine.Stop(ctx, &mdbmv.StopOptions{Timeout: 100 * time.Millisecond})
			requireCode(t, err, mdbmv.ShutdownFlushFailed)
			if time.Since(before) > 2500*time.Millisecond {
				t.Fatal("cleanup exceeded shared allowance")
			}
			requireCode(t, <-refresh, mdbmv.RefreshFailed)
			if err := engine.Stop(ctx, nil); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestEngineNormalStopFinishesAcceptedFanoutAndKeepsRenewal(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{}, 1)
			release := make(chan struct{})
			var block atomic.Bool
			var once sync.Once
			defer once.Do(func() { close(release) })
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if !block.Load() || e.CommandName != "find" {
					return
				}
				name, _ := e.Command.Lookup("find").StringValueOK()
				if name != "orders" || e.Command.Lookup("filter", "$or").Type == 0 {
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
			config := engineConfig()
			op := int64(2000)
			config.Options.OperationTimeoutMs = &op
			config.Lookups = []mdbmv.Lookup{{Collection: "customers", LocalField: "customerId", As: "customer", Fields: []string{"name"}}}
			if err := db.CreateCollection(ctx, "customers"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("customers").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "name", Value: "old"}}); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 6; i++ {
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: i}, {Key: "status", Value: "ok"}, {Key: "customerId", Value: 1}}); err != nil {
					t.Fatal(err)
				}
			}
			var engine mdbmv.Engine
			cleanupEngine(t, &engine)
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			block.Store(true)
			if _, err := db.Collection("customers").UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "new"}}}}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			heartbeat := refreshLease(t, ctx, db).Lookup("lastHeartbeatAt").DateTime()
			stopped := make(chan error, 1)
			go func() { stopped <- engine.Stop(ctx, &mdbmv.StopOptions{Timeout: 4 * time.Second}) }()
			awaitSource(t, ctx, func() bool { return engine.Health().ShuttingDown })
			awaitSource(t, ctx, func() bool { return refreshLease(t, ctx, db).Lookup("lastHeartbeatAt").DateTime() > heartbeat })
			once.Do(func() { close(release) })
			if err := <-stopped; err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 6; i++ {
				assertBSON(t, readOutput(t, ctx, db, i).Lookup("customer", "name"), "new")
			}
			if engine.Health().Views[0].StreamsOpen != 0 {
				t.Fatal("stopped fanout left streams open")
			}
		})
	}
}

func TestEngineRenewalFailureCannotReportSuccessfulDrain(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			fanout := make(chan struct{}, 1)
			renewal := make(chan struct{}, 1)
			var blockFanout, blockRenew atomic.Bool
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if e.CommandName == "find" && blockFanout.Load() {
					name, _ := e.Command.Lookup("find").StringValueOK()
					if name == "orders" && e.Command.Lookup("filter", "$or").Type != 0 {
						select {
						case fanout <- struct{}{}:
						default:
						}
						<-ctx.Done()
					}
				}
				if e.CommandName == "update" && blockRenew.Load() {
					updates, _ := e.Command.Lookup("updates").ArrayOK()
					items, _ := updates.Values()
					if len(items) > 0 {
						pipeline, _ := items[0].Document().Lookup("u").ArrayOK()
						stages, _ := pipeline.Values()
						if len(stages) > 0 && stages[0].Document().Lookup("$set", "expiresAt").Type != 0 {
							select {
							case renewal <- struct{}{}:
							default:
							}
							<-ctx.Done()
						}
					}
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			config := engineConfig()
			op := int64(2000)
			config.Options.OperationTimeoutMs = &op
			config.Lookups = []mdbmv.Lookup{{Collection: "customers", LocalField: "customerId", As: "customer", Fields: []string{"name"}}}
			if err := db.CreateCollection(ctx, "customers"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("customers").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "name", Value: "old"}}); err != nil {
				t.Fatal(err)
			}
			var engine mdbmv.Engine
			cleanupEngine(t, &engine)
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			blockFanout.Store(true)
			if _, err := db.Collection("customers").UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "new"}}}}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-fanout:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			blockRenew.Store(true)
			select {
			case <-renewal:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			err := engine.Stop(ctx, &mdbmv.StopOptions{Timeout: 5 * time.Second})
			requireCode(t, err, mdbmv.ShutdownFlushFailed)
		})
	}
}
