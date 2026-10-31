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

func engineConfig() mdbmv.Config {
	config := orderConfig()[0]
	renew := int64(1000)
	operation := int64(1000)
	config.Options = &mdbmv.Options{LockRenewIntervalMs: &renew, OperationTimeoutMs: &operation}
	return config
}
func cleanupEngine(t *testing.T, e *mdbmv.Engine) {
	t.Helper()
	t.Cleanup(func() {
		if err := e.Stop(context.Background(), &mdbmv.StopOptions{Force: true}); err != nil {
			t.Error(err)
		}
	})
}

func TestEngineConcurrentStartsShareSuccessfulStartup(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			var block atomic.Bool
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if block.Load() && e.CommandName == "buildInfo" {
					select {
					case reached <- struct{}{}:
					default:
					}
					select {
					case <-release:
					case <-ctx.Done():
					}
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			var engine mdbmv.Engine
			cleanupEngine(t, &engine)
			block.Store(true)
			first := make(chan error, 1)
			go func() { first <- engine.Start(ctx, db, orderConfig(), nil) }()
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// This caller's invalid arguments cannot replace the in-flight startup.
			second := make(chan error, 1)
			go func() { second <- engine.Start(ctx, nil, nil, nil) }()
			select {
			case err := <-second:
				t.Fatalf("second start did not await startup: %v", err)
			case <-time.After(30 * time.Millisecond):
			}
			once.Do(func() { close(release) })
			if err := <-first; err != nil {
				t.Fatal(err)
			}
			requireCode(t, <-second, mdbmv.AlreadyStarted)
		})
	}
}

func TestEngineForcedStopDiscardsAcceptedWorkAndReplaysOnRestart(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := engineConfig()
			delay := int64(60000)
			config.Options.DebounceMs = &delay
			var engine mdbmv.Engine
			cleanupEngine(t, &engine)
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			first := *engine.Health().InstanceID
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "replay"}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Views[0].Streams[0].InFlightEvents == 1 })
			before := sourceResume(t, ctx, db).Lookup("revision").Int64()
			if err := engine.Stop(ctx, &mdbmv.StopOptions{Force: true}); err != nil {
				t.Fatal(err)
			}
			if after := sourceResume(t, ctx, db).Lookup("revision").Int64(); after != before {
				t.Fatal("forced stop checkpointed abandoned work")
			}
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			if first == *engine.Health().InstanceID {
				t.Fatal("instance reused")
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "replay")
		})
	}
}

func TestEngineConcurrentRefreshStopAndRestartAfterDrainDeadline(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{}, 1)
			var block atomic.Bool
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if !block.Load() || e.CommandName != "find" {
					return
				}
				name, _ := e.Command.Lookup("find").StringValueOK()
				if name != "orders" || e.Command.Lookup("sort", "_id").Type == 0 {
					return
				}
				select {
				case reached <- struct{}{}:
				default:
				}
				<-ctx.Done()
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
			queued := make(chan error, 1)
			go func() { queued <- engine.RefreshFullView(ctx, "orders_mv") }()
			stopped := make(chan error, 1)
			go func() { stopped <- engine.Stop(ctx, &mdbmv.StopOptions{Timeout: 150 * time.Millisecond}) }()
			awaitSource(t, ctx, func() bool { return engine.Health().ShuttingDown })
			requireCode(t, engine.RefreshFullView(ctx, "missing"), mdbmv.ShuttingDown)
			requireCode(t, <-queued, mdbmv.ShuttingDown)
			secondStop := make(chan error, 1)
			go func() { secondStop <- engine.Stop(ctx, nil) }()
			restart := make(chan error, 1)
			go func() { restart <- engine.Start(ctx, db, []mdbmv.Config{config}, nil) }()
			requireCode(t, <-stopped, mdbmv.ShutdownFlushFailed)
			requireCode(t, <-secondStop, mdbmv.ShutdownFlushFailed)
			requireCode(t, <-refresh, mdbmv.RefreshFailed)
			block.Store(false)
			if err := <-restart; err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
		})
	}
}

func TestEngineFailedConcurrentStartupIsSharedAndStopWaits(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			var block atomic.Bool
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if block.Load() && e.CommandName == "buildInfo" {
					select {
					case reached <- struct{}{}:
					default:
					}
					select {
					case <-release:
					case <-ctx.Done():
					}
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			config := engineConfig()
			config.Source.Collection = "missing"
			var engine mdbmv.Engine
			cleanupEngine(t, &engine)
			block.Store(true)
			first := make(chan error, 1)
			go func() { first <- engine.Start(ctx, db, []mdbmv.Config{config}, nil) }()
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			second := make(chan error, 1)
			go func() { second <- engine.Start(ctx, nil, nil, nil) }()
			stopped := make(chan error, 1)
			go func() { stopped <- engine.Stop(ctx, nil) }()
			select {
			case err := <-stopped:
				t.Fatalf("stop bypassed startup: %v", err)
			case <-time.After(30 * time.Millisecond):
			}
			once.Do(func() { close(release) })
			firstErr := <-first
			requireCode(t, firstErr, mdbmv.UnsupportedDeployment)
			secondErr := <-second
			if secondErr != firstErr {
				t.Fatalf("concurrent startup did not share failure: %v / %v", firstErr, secondErr)
			}
			if err := <-stopped; err != nil {
				t.Fatal(err)
			}
			if engine.Health().Live {
				t.Fatal("failed startup left live tasks")
			}
			if err := engine.Start(ctx, db, []mdbmv.Config{engineConfig()}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
		})
	}
}

func TestEngineCanceledRefreshWaiterCannotAdmitQueuedRefreshDuringStop(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			var block atomic.Bool
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if !block.Load() || e.CommandName != "find" {
					return
				}
				name, _ := e.Command.Lookup("find").StringValueOK()
				if name != "orders" || e.Command.Lookup("sort", "_id").Type == 0 {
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
			var engine mdbmv.Engine
			cleanupEngine(t, &engine)
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			generation := refreshLease(t, ctx, db).Lookup("refreshGeneration").Int64()
			block.Store(true)
			firstCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			first := make(chan error, 1)
			go func() { first <- engine.RefreshFullView(firstCtx, "orders_mv") }()
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			cancel()
			requireCode(t, <-first, mdbmv.RefreshFailed)
			second := make(chan error, 1)
			go func() { second <- engine.RefreshFullView(ctx, "orders_mv") }()
			select {
			case err := <-second:
				t.Fatalf("queued refresh did not wait: %v", err)
			case <-time.After(30 * time.Millisecond):
			}
			stopped := make(chan error, 1)
			go func() { stopped <- engine.Stop(ctx, &mdbmv.StopOptions{Timeout: 2 * time.Second}) }()
			select {
			case err := <-second:
				requireCode(t, err, mdbmv.ShuttingDown)
			case <-time.After(time.Second):
				t.Fatal("queued request ignored shutdown")
			}
			once.Do(func() { close(release) })
			if err := <-stopped; err != nil {
				t.Fatal(err)
			}
			after := refreshLease(t, ctx, db).Lookup("refreshGeneration").Int64()
			if after != generation+1 {
				t.Fatalf("shutdown admitted an extra rebuild: %d -> %d", generation, after)
			}
		})
	}
}

func TestEngineRefreshRechecksShutdownAfterWaitingForWriter(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reached := make(chan struct{}, 1)
			var armed atomic.Bool
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if e.CommandName == "buildInfo" && armed.CompareAndSwap(true, false) {
					reached <- struct{}{}
					<-ctx.Done()
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			config := engineConfig()
			// Arm after Start: sharded setup can repeat deployment preflight.
			// The barrier targets the next writer operation, never startup.
			operation := int64(5000)
			config.Options.OperationTimeoutMs = &operation
			var engine mdbmv.Engine
			cleanupEngine(t, &engine)
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			armed.Store(true)
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			refresh := make(chan error, 1)
			go func() { refresh <- engine.RefreshFullView(ctx, "orders_mv") }()
			select {
			case err := <-refresh:
				t.Fatalf("request did not wait for writer: %v", err)
			case <-time.After(30 * time.Millisecond):
			}
			if err := engine.Stop(ctx, &mdbmv.StopOptions{Force: true}); err != nil {
				t.Fatal(err)
			}
			requireCode(t, <-refresh, mdbmv.ShuttingDown)
		})
	}
}
