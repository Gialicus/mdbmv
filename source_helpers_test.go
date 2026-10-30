package mdbmv_test

import (
	"context"
	"sync"
	"sync/atomic"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

// causalGuardBarrier observes a delivered event and blocks the first subsequent
// transaction guard. Each caller supplies its own fault and outcome assertions.
type causalGuardBarrier struct {
	monitor     *event.CommandMonitor
	guarded     chan bson.Timestamp
	release     chan struct{}
	once        sync.Once
	mu          sync.Mutex
	delivered   bson.Timestamp
	intercepted atomic.Bool
}

func newCausalGuardBarrier() *causalGuardBarrier {
	b := &causalGuardBarrier{guarded: make(chan bson.Timestamp, 1), release: make(chan struct{})}
	b.monitor = &event.CommandMonitor{
		Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
			if e.CommandName != "aggregate" && e.CommandName != "getMore" {
				return
			}
			for _, field := range []string{"firstBatch", "nextBatch"} {
				if a, ok := e.Reply.Lookup("cursor", field).ArrayOK(); ok {
					items, _ := a.Values()
					for _, item := range items {
						doc, ok := item.DocumentOK()
						if !ok {
							continue
						}
						if _, ok := doc.Lookup("operationType").StringValueOK(); !ok {
							continue
						}
						sec, inc, ok := doc.Lookup("clusterTime").TimestampOK()
						if ok {
							b.mu.Lock()
							b.delivered = bson.Timestamp{T: sec, I: inc}
							b.mu.Unlock()
						}
					}
				}
			}
		},
		Started: func(ctx context.Context, e *event.CommandStartedEvent) {
			if e.CommandName != "update" {
				return
			}
			if start, _ := e.Command.Lookup("startTransaction").BooleanOK(); !start {
				return
			}
			if b.eventTime() == (bson.Timestamp{}) || !b.intercepted.CompareAndSwap(false, true) {
				return
			}
			sec, inc, _ := e.Command.Lookup("readConcern", "afterClusterTime").TimestampOK()
			b.guarded <- bson.Timestamp{T: sec, I: inc}
			select {
			case <-b.release:
			case <-ctx.Done():
			}
		},
	}
	return b
}
func (b *causalGuardBarrier) eventTime() bson.Timestamp {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.delivered
}
func (b *causalGuardBarrier) resume() { b.once.Do(func() { close(b.release) }) }
