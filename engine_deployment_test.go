package mdbmv_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"mdbmv"
)

func TestEngineRetriesClosedConnectionsBeyondRound(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			var failures atomic.Int64
			var retryRounds atomic.Int64
			db, ctx := setupFixture(t, uri, &event.CommandMonitor{Failed: func(_ context.Context, e *event.CommandFailedEvent) {
				if e.CommandName == "aggregate" {
					failures.Add(1)
				}
			}})
			config := boundedSourceConfig(1, 1)
			// Leave a quiet observation interval for faults to reach processing,
			// rather than spending the failpoint on health aggregate commands.
			config.Options.LockRenewIntervalMs = sourceInt(10000)
			config.Options.FlushAttemptLimit = sourceInt(2)
			// Initialize with the normal setup retry budget before lowering the
			// processing round to two attempts for this fault scenario.
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			var engine mdbmv.Engine
			observer := mdbmv.ObserverFunc(func(e mdbmv.Event) {
				if e.Kind == "retry_exhausted" && e.Metric == "retry_round_total" {
					retryRounds.Add(e.Value)
				}
			})
			if err := engine.Start(ctx, db, []mdbmv.Config{config}, observer); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = engine.Stop(context.Background(), &mdbmv.StopOptions{Force: true, Timeout: time.Second}) })
			awaitSource(t, ctx, func() bool { return engine.Health().Ready })
			failures.Store(0)
			retryRounds.Store(0)
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 8}}, bson.D{
				{Key: "failCommands", Value: bson.A{"aggregate"}}, {Key: "closeConnection", Value: true},
			})
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "after-network-failures"}}); err != nil {
				t.Fatal(err)
			}
			awaitSource(t, ctx, func() bool {
				var out bson.Raw
				err := db.Collection("orders_mv").FindOne(ctx, bson.D{{Key: "_id", Value: 1}}).Decode(&out)
				status, _ := out.Lookup("status").StringValueOK()
				return err == nil && status == "after-network-failures" && engine.Health().Ready && retryRounds.Load() > 0
			})
			if failures.Load() < 8 {
				t.Fatalf("expected eight actual closed-connection failures beyond retry limit 2, got %d", failures.Load())
			}
			n, err := db.Collection("_mv_dead_letters").CountDocuments(ctx, bson.D{})
			if err != nil || n != 0 {
				t.Fatalf("network failures became dead letters: %d %v", n, err)
			}
			if err := engine.Stop(ctx, &mdbmv.StopOptions{Timeout: 5 * time.Second}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// This opt-in test controls only the dedicated three-voter Docker fixture.
// Recreate it before each run: rolling replacement intentionally changes patch.
func TestEngineConvergesAcrossStepdownAndRollingPatch(t *testing.T) {
	if os.Getenv("MDBMV_TEST_DEPLOYMENT") != "1" {
		t.Skip("set MDBMV_TEST_DEPLOYMENT=1 with a fresh deployment09 Docker fixture")
	}
	barrier := newCausalGuardBarrier()
	defer barrier.resume()
	db, _ := setupFixture(t, "mongodb://localhost:27200,localhost:27201,localhost:27202/?replicaSet=deploy09", barrier.monitor)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	db = db.Client().Database(db.Name(), options.Database().SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.Majority()))
	if err := db.CreateCollection(ctx, "customers"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection("customers").InsertOne(ctx, bson.D{{Key: "_id", Value: 7}, {Key: "name", Value: int64(0)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "customerId", Value: 7}, {Key: "status", Value: int64(0)}}); err != nil {
		t.Fatal(err)
	}
	config := engineConfig()
	config.Options.DebounceMs = sourceInt(10)
	config.Options.ThrottleMs = sourceInt(0)
	config.Options.RetryMaxMs = sourceInt(100)
	config.Lookups = []mdbmv.Lookup{{Collection: "customers", LocalField: "customerId", As: "customer", Fields: []string{"name"}}}
	var engine mdbmv.Engine
	cleanupEngine(t, &engine)
	if err := engine.Start(ctx, db, []mdbmv.Config{config}, nil); err != nil {
		t.Fatal(err)
	}
	awaitSource(t, ctx, func() bool { return engine.Health().Ready })
	before := sourceResume(t, ctx, db).Lookup("revision").Int64()
	if _, err := db.Collection("orders").UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: int64(1)}}}}); err != nil {
		t.Fatal(err)
	}
	select {
	case bound := <-barrier.guarded:
		if !timestampAtLeast(bound, barrier.eventTime()) {
			t.Fatal("first transaction predates delivered event")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if sourceResume(t, ctx, db).Lookup("revision").Int64() != before {
		t.Fatal("event checkpointed before guarded application")
	}
	seq := int64(1)
	for _, action := range []string{"stepdown", "upgrade"} {
		t.Run(action, func(t *testing.T) {
			maintenanceCtx, stop := context.WithTimeout(ctx, 2*time.Minute)
			done := make(chan struct{})
			var output []byte
			var maintenanceErr error
			go func() {
				output, maintenanceErr = exec.CommandContext(maintenanceCtx, "bash", "scripts/mongodb-deployment-env.sh", action).CombinedOutput()
				close(done)
			}()
			defer func() { stop(); <-done }()
			barrier.resume()
			ticker := time.NewTicker(50 * time.Millisecond)
			defer ticker.Stop()
			writes := 0
			lastStatus, lastName := int64(0), int64(0)
		maintenance:
			for {
				select {
				case <-done:
					break maintenance
				case <-ticker.C:
					seq++
					writeCtx, finish := context.WithTimeout(ctx, 5*time.Second)
					_, sourceErr := db.Collection("orders").UpdateOne(writeCtx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: seq}}}})
					_, lookupErr := db.Collection("customers").UpdateOne(writeCtx, bson.D{{Key: "_id", Value: 7}}, bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: seq}}}})
					var out bson.Raw
					readErr := db.Collection("orders_mv").FindOne(writeCtx, bson.D{{Key: "_id", Value: 1}}).Decode(&out)
					finish()
					for _, err := range []error{sourceErr, lookupErr, readErr} {
						if err != nil && !deploymentInfrastructureError(err) {
							t.Fatal(err)
						}
					}
					if sourceErr == nil && lookupErr == nil {
						writes++
					}
					if readErr == nil {
						status, statusOK := out.Lookup("status").Int64OK()
						name, nameOK := out.Lookup("customer", "name").Int64OK()
						if !statusOK || !nameOK || status < lastStatus || name < lastName {
							t.Fatalf("output regressed during maintenance: %v -> %v, %v -> %v", lastStatus, status, lastName, name)
						}
						lastStatus, lastName = status, name
					}
				}
			}
			if maintenanceErr != nil {
				t.Fatalf("%s: %v\n%s", action, maintenanceErr, output)
			}
			t.Logf("%s: %sconcurrent source/lookup write pairs: %d", action, output, writes)
			if writes == 0 {
				t.Fatal("maintenance did not overlap acknowledged writes")
			}
			// Stop producing and establish an independent, exact final state.
			seq++
			for _, target := range []struct {
				collection, field string
				id                int
			}{{"orders", "status", 1}, {"customers", "name", 7}} {
				if _, err := db.Collection(target.collection).UpdateOne(ctx, bson.D{{Key: "_id", Value: target.id}}, bson.D{{Key: "$set", Value: bson.D{{Key: target.field, Value: seq}}}}); err != nil {
					t.Fatal(err)
				}
			}
			awaitSource(t, ctx, func() bool {
				var out bson.Raw
				err := db.Collection("orders_mv").FindOne(ctx, bson.D{{Key: "_id", Value: 1}}).Decode(&out)
				status, _ := out.Lookup("status").Int64OK()
				name, _ := out.Lookup("customer", "name").Int64OK()
				return err == nil && status == seq && name == seq && engine.Health().Ready
			})
			if n, err := db.Collection("_mv_dead_letters").CountDocuments(ctx, bson.D{}); err != nil || n != 0 {
				t.Fatalf("maintenance produced dead letters: %d %v", n, err)
			}
		})
		if t.Failed() {
			return
		}
	}
	if err := engine.Stop(ctx, &mdbmv.StopOptions{Timeout: 5 * time.Second}); err != nil {
		// A retired cursor can fail killCursors on the old primary. The
		// contract preserves cleanup diagnostics even after stream recovery.
		requireCode(t, err, mdbmv.ShutdownCleanupFailed)
		if !deploymentCleanupInfrastructure(errors.Unwrap(err)) {
			t.Fatalf("unexpected cleanup cause: %v", errors.Unwrap(err))
		}
		t.Logf("reported infrastructure cleanup diagnostic: %v", errors.Unwrap(err))
	}
	h := engine.Health()
	if h.Live || h.Ready || h.Views[0].StreamsOpen != 0 {
		t.Fatalf("shutdown left local tasks/cursors: %+v", h)
	}
	if err := engine.Stop(ctx, nil); err != nil {
		t.Fatal("second stop must be a no-op:", err)
	}
	if err := db.Client().Ping(ctx, nil); err != nil {
		t.Fatal("borrowed client unusable:", err)
	}
}

func deploymentCleanupInfrastructure(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range joined.Unwrap() {
			if !deploymentCleanupInfrastructure(cause) {
				return false
			}
		}
		return len(joined.Unwrap()) > 0
	}
	return err != nil && deploymentInfrastructureError(err)
}

func deploymentInfrastructureError(err error) bool {
	if mongo.IsNetworkError(err) || mongo.IsTimeout(err) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var server mongo.ServerError
	if errors.As(err, &server) {
		if server.HasErrorLabel("TransientTransactionError") || server.HasErrorLabel("RetryableWriteError") {
			return true
		}
		for _, code := range []int{6, 7, 91, 189, 10107, 11600, 11602, 13435} {
			if server.HasErrorCode(code) {
				return true
			}
		}
	}
	return false
}
