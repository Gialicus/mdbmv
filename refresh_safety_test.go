package mdbmv_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"mdbmv"
)

// Hold the real Unauthorized response until epoch cancellation. Its terminal
// result must survive quiescence even though MongoDB namespaces remain valid.
func terminalReaderBarrier() (*event.CommandMonitor, <-chan struct{}, <-chan struct{}, func()) {
	failed := make(chan struct{}, 1)
	retired := make(chan struct{}, 1)
	release := make(chan struct{})
	var intercepted atomic.Bool
	var once sync.Once
	monitor := &event.CommandMonitor{Failed: func(ctx context.Context, e *event.CommandFailedEvent) {
		if e.CommandName != "getMore" || !intercepted.CompareAndSwap(false, true) {
			return
		}
		failed <- struct{}{}
		<-ctx.Done()
		retired <- struct{}{}
		<-release
	}}
	return monitor, failed, retired, func() { once.Do(func() { close(release) }) }
}

func TestRefreshRequestCannotDiscardRetiredTerminalFailure(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			monitor, failed, retired, resume := terminalReaderBarrier()
			defer resume()
			db, ctx := setupFixture(t, uri, monitor)
			config := orderConfig()[0]
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "terminal-request")
			_, done := runTestView(t, ctx, tenure)
			awaitRefresh(t, ctx, db)
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{"getMore"}}, {Key: "errorCode", Value: int32(13)}, {Key: "errorLabels", Value: bson.A{}}})
			select {
			case <-failed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			result := make(chan error, 1)
			go func() { result <- tenure.Refresh(ctx) }()
			select {
			case <-retired:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			resume()
			select {
			case err := <-result:
				requireCode(t, err, mdbmv.RefreshFailed)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case err := <-done:
				requireCode(t, err, mdbmv.StateMismatch)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			assertBSON(t, refreshLease(t, ctx, db).Lookup("broken"), true)
			assertBSON(t, refreshLease(t, ctx, db).Lookup("refreshGeneration"), int64(1))
		})
	}
}

func TestRefreshQueryFailureCannotHideReaderSafetyFailure(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			reader, failed, retired, resumeReader := terminalReaderBarrier()
			defer resumeReader()
			scan, reached, resumeScan := refreshScanBarrier("orders", 1)
			defer resumeScan()
			monitor := &event.CommandMonitor{Started: scan.Started, Failed: reader.Failed}
			db, ctx := setupFixture(t, uri, monitor)
			config := orderConfig()[0]
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "terminal-scan")
			_, done := runTestView(t, ctx, tenure)
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{"getMore"}}, {Key: "errorCode", Value: int32(13)}, {Key: "errorLabels", Value: bson.A{}}})
			select {
			case <-failed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{"find"}}, {Key: "errorCode", Value: int32(8)}, {Key: "errorLabels", Value: bson.A{}}})
			resumeScan()
			// The unattributed scan failure cancels the epoch while the real reader failure waits.
			select {
			case <-retired:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			resumeReader()
			select {
			case err := <-done:
				requireCode(t, err, mdbmv.StateMismatch)
			case <-time.After(5 * time.Second):
				t.Fatal("Run resumed after a terminal reader failure")
			}
			assertBSON(t, refreshLease(t, ctx, db).Lookup("broken"), true)
			assertBSON(t, refreshLease(t, ctx, db).Lookup("refreshGeneration"), int64(1))
		})
	}
}

func TestRefreshCancellationCannotDiscardTerminalFailure(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			monitor, failed, retired, resume := terminalReaderBarrier()
			defer resume()
			db, ctx := setupFixture(t, uri, monitor)
			config := orderConfig()[0]
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			writer := newTestWriter(t, db, config)
			tenure := acquireTestTenure(t, ctx, writer, "terminal-cancellation")
			cancel, done := runTestView(t, ctx, tenure)
			awaitRefresh(t, ctx, db)
			configureWriterFailure(t, ctx, db, bson.D{{Key: "times", Value: 1}}, bson.D{{Key: "failCommands", Value: bson.A{"getMore"}}, {Key: "errorCode", Value: int32(13)}, {Key: "errorLabels", Value: bson.A{}}})
			select {
			case <-failed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			cancel()
			select {
			case <-retired:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			resume()
			select {
			case err := <-done:
				requireCode(t, err, mdbmv.StateMismatch)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// Persistence may have been canceled; this writer must retain the local
			// safety failure and refuse reacquisition even if shared state is unchanged.
			_, err := writer.Acquire(ctx, "must-not-reacquire")
			requireCode(t, err, mdbmv.BrokenView)
		})
	}
}
