package mdbmv_test

import (
	"context"
	"go.mongodb.org/mongo-driver/v2/bson"
	"mdbmv"
	"testing"
	"time"
)

func TestEngineBeforeStartAndInvalidAdmission(t *testing.T) {
	var engine mdbmv.Engine
	h := engine.Health()
	if h.InstanceID != nil || h.Live || h.Ready || len(h.Views) != 0 {
		t.Fatalf("initial health: %+v", h)
	}
	if err := engine.Stop(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	requireCode(t, engine.Start(context.Background(), nil, orderConfig(), nil), mdbmv.InvalidConfig)
	requireCode(t, engine.Stop(context.Background(), &mdbmv.StopOptions{Timeout: -time.Second}), mdbmv.InvalidConfig)
	requireCode(t, engine.RefreshFullView(context.Background(), "missing"), mdbmv.UnknownView)
	if engine.Health().Live {
		t.Fatal("failed startup launched tasks")
	}
}

func TestEngineRunsStopsAndRestartsBorrowedClient(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := orderConfig()[0]
			renew := int64(1000)
			operation := int64(1000)
			config.Options = &mdbmv.Options{LockRenewIntervalMs: &renew, OperationTimeoutMs: &operation}
			var engine mdbmv.Engine
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, mdbmv.ObserverFunc(func(mdbmv.Event) { panic("sink failed") })); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := engine.Stop(context.Background(), &mdbmv.StopOptions{Force: true, Timeout: time.Second}); err != nil {
					t.Error(err)
				}
			})
			requireCode(t, engine.Start(ctx, db, orderConfig(), nil), mdbmv.AlreadyStarted)
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			first := *engine.Health().InstanceID
			h := engine.Health()
			*h.InstanceID = "changed"
			h.Views[0].ViewName = "changed"
			*h.Views[0].Fence = 999
			if *engine.Health().InstanceID != first || engine.Health().Views[0].ViewName != "orders_mv" || *engine.Health().Views[0].Fence == 999 {
				t.Fatal("health shares mutable state")
			}
			if err := engine.RefreshFullView(ctx, "orders_mv"); err != nil {
				t.Fatal(err)
			}
			if err := engine.Stop(ctx, &mdbmv.StopOptions{Timeout: 3 * time.Second}); err != nil {
				t.Fatal(err)
			}
			h = engine.Health()
			if h.Live || h.Ready || h.InstanceID == nil {
				t.Fatalf("stopped health: %+v", h)
			}
			if err := db.Client().Ping(ctx, nil); err != nil {
				t.Fatal(err)
			}
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			if *engine.Health().InstanceID == first {
				t.Fatal("restart reused instance")
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
		})
	}
}

func TestEngineStopDrainsAcceptedEventsWithoutDebounce(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := orderConfig()[0]
			delay := int64(60000)
			renew := int64(1000)
			operation := int64(1000)
			limit := int64(1)
			config.Options = &mdbmv.Options{DebounceMs: &delay, ThrottleMs: &delay, LockRenewIntervalMs: &renew, OperationTimeoutMs: &operation, MaxBufferSize: &limit, MaxInFlightEvents: &limit}
			var engine mdbmv.Engine
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = engine.Stop(context.Background(), &mdbmv.StopOptions{Force: true}) })
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "drained"}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Views[0].Streams[0].InFlightEvents == 1 })
			start := time.Now()
			if err := engine.Stop(ctx, &mdbmv.StopOptions{Timeout: 2 * time.Second}); err != nil {
				t.Fatal(err)
			}
			if time.Since(start) > 4*time.Second {
				t.Fatal("stop ignored finite deadline")
			}
			assertBSON(t, readOutput(t, ctx, db, 1).Lookup("status"), "drained")
			if engine.Health().Views[0].StreamsOpen != 0 {
				t.Fatal("orphan cursor")
			}
		})
	}
}
