package mdbmv_test

import (
	"context"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mdbmv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestEngineIdleLeaderAndStandbyExpireFailedObservations(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			var block atomic.Bool
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if !block.Load() || e.CommandName != "aggregate" {
					return
				}
				name, _ := e.Command.Lookup("aggregate").StringValueOK()
				if name != "_mv_leases" {
					return
				}
				<-ctx.Done()
			}}
			db, ctx := setupFixture(t, uri, monitor)
			config := engineConfig()
			var leader, standby mdbmv.Engine
			cleanupEngine(t, &standby)
			cleanupEngine(t, &leader)
			if err := leader.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return leader.Health().Ready })
			if err := standby.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return standby.Health().Ready })
			time.Sleep(2300 * time.Millisecond)
			if !leader.Health().Ready || !standby.Health().Ready || standby.Health().Views[0].Role != "standby" {
				t.Fatal("idle holders became unhealthy")
			}
			block.Store(true)
			awaitSource(t, ctx, func() bool { return !leader.Health().Ready && !standby.Health().Ready })
			h := standby.Health()
			if h.Views[0].ObservationFresh {
				t.Fatal("failed observation stayed fresh")
			}
			// health must not await the blocked database operation.
			before := time.Now()
			for i := 0; i < 1000; i++ {
				_ = standby.Health()
			}
			if time.Since(before) > 100*time.Millisecond {
				t.Fatal("health blocked on database")
			}
			block.Store(false)
			awaitSource(t, ctx, func() bool { return leader.Health().Ready && standby.Health().Ready })
		})
	}
}

func TestEngineObserverSaturationCannotBlockCheckpoints(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := engineConfig()
			zero := int64(0)
			config.Options.DebounceMs = &zero
			config.Options.ThrottleMs = &zero
			release := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			entered := make(chan struct{}, 1)
			observer := mdbmv.ObserverFunc(func(mdbmv.Event) {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release
			})
			var engine mdbmv.Engine
			cleanupEngine(t, &engine)
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, observer); err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			docs := make([]any, 140)
			for i := range docs {
				docs[i] = bson.D{{Key: "_id", Value: i}, {Key: "status", Value: "unblocked"}}
			}
			if _, err := db.Collection("orders").InsertMany(ctx, docs); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool {
				n, err := db.Collection("orders_mv").CountDocuments(ctx, bson.D{})
				return err == nil && n == 140
			})
			// At least 140 checkpoint events plus metrics overflow the documented 128
			// event queue while its one consumer is held at the external sink boundary.
			awaitSource(t, ctx, func() bool { return sourceResume(t, ctx, db).Lookup("revision").Int64() >= 140 })
			once.Do(func() { close(release) })
		})
	}
}

func TestEngineStandbyReportsStallWithoutStealingHealthyLease(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			config := engineConfig()
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			holder := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "external-holder")
			// Fixture represents an external holder with runnable work and a recent
			// heartbeat. Server-side time gives it a progress timestamp older than the
			// threshold while the lease remains unexpired.
			if err := holder.Renew(ctx, mdbmv.LeaseSummary{Ready: true, WorkPending: true, ProgressExpected: true}); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("_mv_leases").UpdateOne(ctx, bson.D{{Key: "_id", Value: config.ViewName}}, bson.A{bson.D{{Key: "$set", Value: bson.D{{Key: "lastProgressAt", Value: bson.D{{Key: "$subtract", Value: bson.A{"$$NOW", 10000}}}}}}}}); err != nil {
				t.Fatal(err)
			}
			var engine mdbmv.Engine
			cleanupEngine(t, &engine)
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { h := engine.Health(); return h.Views[0].ObservationFresh && h.Views[0].Stalled })
			h := engine.Health()
			if h.Ready || h.Views[0].Role != "standby" || h.Views[0].HealthyHolder == nil || *h.Views[0].HealthyHolder {
				t.Fatalf("stalled holder: %+v", h)
			}
			requireCode(t, engine.RefreshFullView(ctx, config.ViewName), mdbmv.NotLeader)
			lease := refreshLease(t, ctx, db)
			assertBSON(t, lease.Lookup("holder"), "external-holder")
			assertBSON(t, lease.Lookup("fence"), holder.Fence())
			// Renewing an idle holder recovers health without requiring data traffic.
			if err := holder.Renew(ctx, mdbmv.LeaseSummary{Ready: true}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			if err := holder.Release(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestEngineLocalSafetyCannotBeHiddenByReadyRemoteHolder(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			var conflict atomic.Bool
			reached := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if !conflict.Load() || e.CommandName != "aggregate" {
					return
				}
				name, _ := e.Command.Lookup("aggregate").StringValueOK()
				if name != "_mv_leases" {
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
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			holder := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "remote-ready")
			runTestView(t, ctx, holder)
			awaitRefresh(t, ctx, db)
			if err := holder.Renew(ctx, mdbmv.LeaseSummary{Ready: true}); err != nil {
				t.Fatal(err)
			}
			var engine mdbmv.Engine
			cleanupEngine(t, &engine)
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			// Replacing a required index is a local safety failure. The next observation
			// is held so no later Acquire can accidentally mask a missing sticky update.
			if err := db.Collection("_mv_resume_tokens").Indexes().DropOne(ctx, "_mv_resume_view_coll_unique"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("_mv_resume_tokens").Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "viewName", Value: 1}}, Options: options.Index().SetName("_mv_resume_view_coll_unique")}); err != nil {
				t.Fatal(err)
			}
			conflict.Store(true)
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			h := engine.Health()
			if h.Ready || h.Views[0].Role != "broken" {
				t.Fatalf("remote sample concealed local safety: %+v", h)
			}
			requireCode(t, engine.RefreshFullView(ctx, config.ViewName), mdbmv.BrokenView)
			once.Do(func() { close(release) })
			if err := engine.Stop(ctx, &mdbmv.StopOptions{Force: true}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
