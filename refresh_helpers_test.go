package mdbmv_test

import (
	"context"
	"sync"
	"sync/atomic"

	"go.mongodb.org/mongo-driver/v2/event"
)

// Pause one sorted scan before its query reaches MongoDB. Cancellation always
// releases the command; resume can be deferred safely even after explicit use.
func refreshScanBarrier(collection string, ordinal int32) (*event.CommandMonitor, <-chan struct{}, func()) {
	reached := make(chan struct{}, 1)
	release := make(chan struct{})
	var scans atomic.Int32
	var once sync.Once
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
		if e.CommandName != "find" {
			return
		}
		name, _ := e.Command.Lookup("find").StringValueOK()
		if name != collection || e.Command.Lookup("sort", "_id").Type == 0 || scans.Add(1) != ordinal {
			return
		}
		reached <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
	}}
	return monitor, reached, func() { once.Do(func() { close(release) }) }
}
