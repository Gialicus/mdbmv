package mdbmv

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Health is an independent snapshot. Mutating it cannot change engine state.
type Health struct {
	InstanceID                *string
	Live, Ready, ShuttingDown bool
	LastStopError             *ErrorCode
	Views                     []ViewHealth
}
type StreamHealth struct {
	Collection                 string
	ResumeGeneration           int64
	PendingIDs, InFlightEvents int
	FanoutActive               bool
}
type ViewHealth struct {
	ViewName, Role                             string
	Mode                                       *string
	BrokenReason                               *string
	Fence                                      *int64
	BaselineEstablished                        bool
	RefreshGeneration                          int64
	RefreshPhase                               string
	StreamsOpen, StreamsExpected               int
	Streams                                    []StreamHealth
	DeadLetterCount, UnresolvedDeadLetterCount *int64
	HealthyHolder                              *bool
	ObservationFresh, Stalled                  bool
}
type viewObservation struct {
	health      ViewHealth
	validUntil  time.Time
	holder      string
	holderReady bool
}

func (e *Engine) Health() Health {
	e.mu.Lock()
	defer e.mu.Unlock()
	h := Health{Views: []ViewHealth{}, Live: e.state == "running" || e.state == "stopping", ShuttingDown: e.state == "stopping"}
	if e.lastStop != "" {
		code := e.lastStop
		h.LastStopError = &code
	}
	if e.cycle == nil {
		return h
	}
	id := e.cycle.id
	h.InstanceID = &id
	h.Ready = h.Live && !h.ShuttingDown
	for _, v := range e.cycle.views {
		v.mu.Lock()
		observation := v.observation
		terminal := v.terminal
		tenure := v.tenure
		v.mu.Unlock()
		vh := observation.health
		vh.ViewName = v.writer.config.ViewName
		if vh.Role == "" {
			vh.Role = "starting"
			vh.RefreshPhase = "none"
		}
		vh.ObservationFresh = time.Now().Before(observation.validUntil)
		// All pointer fields below are newly allocated; observations are immutable.
		vh.Fence = copyPointer(vh.Fence)
		vh.Mode = copyPointer(vh.Mode)
		vh.BrokenReason = copyPointer(vh.BrokenReason)
		vh.HealthyHolder = copyPointer(vh.HealthyHolder)
		vh.DeadLetterCount = copyPointer(vh.DeadLetterCount)
		vh.UnresolvedDeadLetterCount = copyPointer(vh.UnresolvedDeadLetterCount)
		r := v.runtime
		r.mu.Lock()
		authorized := r.authorized
		brokenReason := r.brokenReason
		vh.Streams = nil
		vh.StreamsOpen = 0
		vh.StreamsExpected = len(r.streams)
		for _, name := range observedCollections(v.writer.config) {
			s := r.streams[name]
			if s.open {
				vh.StreamsOpen++
			}
			vh.Streams = append(vh.Streams, StreamHealth{Collection: name, ResumeGeneration: s.generation, PendingIDs: s.pending, InFlightEvents: s.inFlight, FanoutActive: s.fanout})
		}
		if tenure != nil {
			mode := "active"
			if r.refreshing {
				mode = "refreshing"
			} else if r.retrying > 0 {
				mode = "retrying"
			}
			vh.Mode = &mode
		}
		r.mu.Unlock()
		if brokenReason != "" {
			vh.Role = "broken"
			vh.BrokenReason = &brokenReason
			vh.Mode = nil
		}
		if errorCode(terminal) == BrokenView {
			vh.Role = "broken"
			reason := "view requires operator repair"
			vh.BrokenReason = &reason
		}
		ready := false
		if vh.ObservationFresh && vh.HealthyHolder != nil && *vh.HealthyHolder {
			if vh.Role == "leader" {
				ready = authorized && tenure != nil && observation.holder == id && vh.Mode != nil && *vh.Mode == "active" && vh.BaselineEstablished && vh.StreamsOpen == vh.StreamsExpected && !vh.Stalled
			} else if vh.Role == "standby" {
				ready = observation.holderReady
			}
		}
		h.Ready = h.Ready && ready
		h.Views = append(h.Views, vh)
	}
	return h
}
func copyPointer[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// Server time determines expiry/heartbeat/stall. The local monotonic deadline
// starts BEFORE the request, so network latency cannot extend cached authority.
func (v *engineView) observe(ctx context.Context, id string) error {
	w := v.writer
	o := w.config.Options
	started := time.Now()
	bounded, cancel := context.WithTimeout(ctx, w.store.timeout)
	defer cancel()
	cursor, err := w.store.db.Collection(leasesCollection).Aggregate(bounded, []bson.D{
		{{Key: "$match", Value: idFilter(w.config.ViewName)}},
		{{Key: "$set", Value: bson.D{{Key: "_observedNow", Value: "$$NOW"}}}},
	}, options.Aggregate().SetBatchSize(1).SetCollation(binaryCollation()))
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := w.store.cleanupContext()
		defer cancel()
		v.runtime.cleanupError(cursor.Close(cleanup))
	}()
	if !cursor.Next(bounded) {
		if err := cursor.Err(); err != nil {
			return err
		}
		return setupError(StateMismatch, "lease missing during observation", nil)
	}
	raw := cursor.Current
	if err = validateLease(raw, v.identity); err != nil {
		return err
	}
	now := raw.Lookup("_observedNow").DateTime()
	remaining := time.Duration(raw.Lookup("expiresAt").DateTime()-now) * time.Millisecond
	ttl := min(2*time.Duration(o.LockRenewIntervalMs)*time.Millisecond, remaining)
	holder, _ := raw.Lookup("holder").StringValueOK()
	if holder == "" {
		ttl = 2 * time.Duration(o.LockRenewIntervalMs) * time.Millisecond
	}
	broken := raw.Lookup("broken").Boolean()
	phase := raw.Lookup("refresh", "phase").StringValue()
	stalled := false
	if raw.Lookup("progressExpected").Boolean() {
		progress, ok := raw.Lookup("lastProgressAt").DateTimeOK()
		stalled = !ok || now-progress >= max(2*o.LockRenewIntervalMs, 2*o.OperationTimeoutMs)
	}
	heartbeat, ok := raw.Lookup("lastHeartbeatAt").DateTimeOK()
	healthy := holder != "" && !broken && remaining > 0 && ok && now-heartbeat <= 2*o.LockRenewIntervalMs && !stalled
	h := ViewHealth{ViewName: w.config.ViewName, Role: "standby", BaselineEstablished: !raw.Lookup("needsRefresh").Boolean() && phase == "none", RefreshGeneration: raw.Lookup("refreshGeneration").Int64(), RefreshPhase: phase, Stalled: stalled}
	if holder != "" {
		h.HealthyHolder = &healthy
		fence := raw.Lookup("fence").Int64()
		h.Fence = &fence
	}
	if holder == id {
		h.Role = "leader"
	}
	if broken {
		h.Role = "broken"
		reason, _ := raw.Lookup("brokenReason").StringValueOK()
		h.BrokenReason = &reason
	}
	filter := bson.D{{Key: "viewName", Value: w.config.ViewName}}
	count, err := w.store.db.Collection(deadLettersCollection).CountDocuments(bounded, filter, options.Count().SetCollation(binaryCollation()))
	if err != nil {
		return err
	}
	h.DeadLetterCount = &count
	unresolved, err := w.store.db.Collection(deadLettersCollection).CountDocuments(bounded, append(filter, bson.E{Key: "resolved", Value: false}), options.Count().SetCollation(binaryCollation()))
	if err != nil {
		return err
	}
	h.UnresolvedDeadLetterCount = &unresolved
	if holder != id {
		for _, name := range observedCollections(w.config) {
			resume, err := w.readStreamResume(bounded, name)
			if err != nil {
				return err
			}
			v.runtime.mu.Lock()
			stream := v.runtime.streams[name]
			stream.generation = resume.Lookup("resumeGeneration").Int64()
			v.runtime.streams[name] = stream
			v.runtime.mu.Unlock()
		}
	}
	v.mu.Lock()
	previous := v.observation.health
	v.observation = viewObservation{health: h, validUntil: started.Add(ttl), holder: holder, holderReady: raw.Lookup("holderReady").Boolean()}
	v.mu.Unlock()
	if previous.Role != h.Role {
		v.runtime.emit(Event{Kind: "role", ViewName: w.config.ViewName, Role: h.Role})
	}
	v.runtime.event("health", "", "unresolved_dead_letters", unresolved)
	v.runtime.event("health", "", "over_capacity_catchup_total", 0)
	stalledMetric := int64(0)
	if stalled {
		stalledMetric = 1
	}
	v.runtime.event("health", "", "stalled_holder", stalledMetric)
	return nil
}
