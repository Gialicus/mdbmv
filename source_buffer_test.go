package mdbmv

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestSourceSchedulingRespectsThrottleAndDebounceCeiling(t *testing.T) {
	base := time.Unix(100, 0)
	o := ResolvedOptions{DebounceMs: 100, MaxWaitMs: 250, ThrottleMs: 1000}
	tests := []struct {
		name                   string
		first, last, completed int64
		want                   int64
	}{
		{"first checkpoint omits throttle", 0, 10, -1, 110},
		{"continuous events cap debounce", 0, 240, -1, 250},
		{"throttle exceeds max wait", 0, 240, 0, 1000},
		{"debounce after old checkpoint", 2000, 2100, 0, 2200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var completed time.Time
			if tt.completed >= 0 {
				completed = base.Add(time.Duration(tt.completed) * time.Millisecond)
			}
			got := sourceEligible(base.Add(time.Duration(tt.first)*time.Millisecond), base.Add(time.Duration(tt.last)*time.Millisecond), completed, o)
			if want := base.Add(time.Duration(tt.want) * time.Millisecond); !got.Equal(want) {
				t.Fatalf("eligibility %v, want %v", got, want)
			}
		})
	}
}
func bufferID(t *testing.T, v any) bson.RawValue {
	t.Helper()
	raw, err := bson.Marshal(bson.D{{Key: "_id", Value: v}})
	if err != nil {
		t.Fatal(err)
	}
	return bson.Raw(raw).Lookup("_id")
}
func TestSourceBufferKeepsLaterGenerationAndCountsBothSlots(t *testing.T) {
	b := newSourceBuffer(2)
	ctx := context.Background()
	id := bufferID(t, int32(1))
	token := bson.Raw{5, 0, 0, 0, 0}
	if err := b.publish(ctx, id, token, bson.Timestamp{T: 3}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := b.take(ctx, time.Time{}, ResolvedOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err = b.publish(ctx, id, token, bson.Timestamp{T: 7}); err != nil {
		t.Fatal(err)
	}
	if len(snapshot.ids) != 1 || snapshot.required.T != 3 || b.pending.required.T != 7 {
		t.Fatal("later publication changed detached generation")
	}
	// Equal numeric IDs of distinct BSON types require a new slot.
	blocked, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err = b.publish(blocked, bufferID(t, int64(1)), token, bson.Timestamp{T: 8}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("over-capacity publication: %v", err)
	}
	b.acknowledge()
	if err = b.publish(ctx, bufferID(t, int64(1)), token, bson.Timestamp{T: 8}); err != nil {
		t.Fatal(err)
	}
	later, err := b.take(ctx, time.Time{}, ResolvedOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(later.ids) != 2 || later.required.T != 8 {
		t.Fatal("generation lost later work or raw identity")
	}
}
func TestSourceBufferCapacityOneWakesOnCheckpointAndCancellation(t *testing.T) {
	b := newSourceBuffer(1)
	ctx := context.Background()
	token := bson.Raw{5, 0, 0, 0, 0}
	id := bufferID(t, nil)
	if err := b.publish(ctx, id, token, bson.Timestamp{}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.take(ctx, time.Time{}, ResolvedOptions{}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- b.publish(ctx, id, token, bson.Timestamp{}) }()
	b.acknowledge()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("slot release did not wake handler")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	// A duplicate needs no slot, but cancellation still has to prevent publication.
	if err := b.publish(canceled, id, token, bson.Timestamp{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled epoch published work: %v", err)
	}
}

func TestSourceReaderRetryRoundResetsAfterCheckpointProgress(t *testing.T) {
	tenure := &Tenure{writer: &Writer{config: NormalizedConfig{Options: ResolvedOptions{FlushAttemptLimit: 2, RetryMinMs: 1, RetryMaxMs: 2000}}}}
	run := &sourceRun{}
	attempts := 0
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	err := tenure.retrySource(ctx, func() error {
		attempts++
		switch attempts {
		case 1:
			return errors.New("temporary reader failure")
		case 2:
			run.checkpoints++
			return errors.New("another failure after checkpoint")
		default:
			return nil
		}
	}, run)
	if err != nil || attempts != 3 {
		t.Fatalf("successful progress did not reset reader retry round: attempts=%d error=%v", attempts, err)
	}
}
