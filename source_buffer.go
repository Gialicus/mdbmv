package mdbmv

import (
	"context"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// One epoch owns this buffer. Discarding the epoch discards both generations;
// snapshot slots are held until its checkpoint is acknowledged.
type sourceBuffer struct {
	mu       sync.Mutex
	changed  chan struct{}
	pending  *sourceSnapshot
	detached *sourceSnapshot
	limit    int
	now      func() time.Time
}
type sourceSnapshot struct {
	ids         []bson.RawValue
	keys        map[string]struct{}
	token       bson.Raw
	required    bson.Timestamp
	first, last time.Time
}

func newSourceBuffer(limit int) *sourceBuffer {
	return &sourceBuffer{changed: make(chan struct{}), limit: limit, now: time.Now}
}
func (b *sourceBuffer) signal() { close(b.changed); b.changed = make(chan struct{}) }
func (b *sourceBuffer) publish(ctx context.Context, id bson.RawValue, token bson.Raw, required bson.Timestamp) error {
	key := string([]byte{byte(id.Type)}) + string(id.Value)
	for {
		b.mu.Lock()
		if err := ctx.Err(); err != nil {
			b.mu.Unlock()
			return err
		}
		used := 0
		if b.detached != nil {
			used += len(b.detached.ids)
		}
		if b.pending != nil {
			used += len(b.pending.ids)
		}
		exists := false
		if b.pending != nil {
			_, exists = b.pending.keys[key]
		}
		if exists || used < b.limit {
			now := b.now()
			if b.pending == nil {
				b.pending = &sourceSnapshot{keys: make(map[string]struct{}), first: now}
			}
			p := b.pending
			if !exists {
				p.keys[key] = struct{}{}
				p.ids = append(p.ids, bson.RawValue{Type: id.Type, Value: append([]byte(nil), id.Value...)})
			}
			p.token = append(p.token[:0], token...)
			p.required = laterTimestamp(p.required, required)
			p.last = now
			b.signal()
			b.mu.Unlock()
			return nil
		}
		changed := b.changed
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

// sourceEligible uses monotonic time, including the throttle after the last
// acknowledged checkpoint. A full buffer does not bypass scheduling.
func sourceEligible(first, last, completed time.Time, o ResolvedOptions) time.Time {
	eligible := last.Add(time.Duration(o.DebounceMs) * time.Millisecond)
	if maxWait := first.Add(time.Duration(o.MaxWaitMs) * time.Millisecond); maxWait.Before(eligible) {
		eligible = maxWait
	}
	if !completed.IsZero() {
		if throttle := completed.Add(time.Duration(o.ThrottleMs) * time.Millisecond); throttle.After(eligible) {
			eligible = throttle
		}
	}
	return eligible
}
func (b *sourceBuffer) take(ctx context.Context, completed time.Time, o ResolvedOptions) (*sourceSnapshot, error) {
	for {
		b.mu.Lock()
		if err := ctx.Err(); err != nil {
			b.mu.Unlock()
			return nil, err
		}
		changed := b.changed
		wait := time.Duration(-1)
		if b.pending != nil {
			wait = sourceEligible(b.pending.first, b.pending.last, completed, o).Sub(b.now())
			if wait <= 0 {
				b.detached = b.pending
				b.pending = nil
				s := b.detached
				b.signal()
				b.mu.Unlock()
				return s, nil
			}
		}
		b.mu.Unlock()
		var timer *time.Timer
		var alarm <-chan time.Time
		if wait >= 0 {
			timer = time.NewTimer(wait)
			alarm = timer.C
		}
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return nil, ctx.Err()
		case <-changed:
		case <-alarm:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}
func (b *sourceBuffer) acknowledge() { b.mu.Lock(); defer b.mu.Unlock(); b.detached = nil; b.signal() }
