package mdbmv

import (
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"
)

// Config is an input view definition. NormalizeConfigs copies all mutable inputs.
type Config struct {
	ViewName string   `json:"viewName"`
	Source   Source   `json:"source"`
	Lookups  []Lookup `json:"lookups,omitempty"`
	Options  *Options `json:"options,omitempty"`
}
type Source struct {
	Collection   string            `json:"collection"`
	Fields       []string          `json:"fields"`
	FieldMapping map[string]string `json:"fieldMapping"`
}
type Lookup struct {
	Collection   string            `json:"collection"`
	LocalField   string            `json:"localField"`
	ForeignField string            `json:"foreignField,omitempty"`
	As           string            `json:"as"`
	Fields       []string          `json:"fields"`
	FieldMapping map[string]string `json:"fieldMapping"`
}

// Options uses pointers to distinguish omitted values from explicit zero.
type Options struct {
	DebounceMs                *int64 `json:"debounceMs,omitempty"`
	ThrottleMs                *int64 `json:"throttleMs,omitempty"`
	MaxWaitMs                 *int64 `json:"maxWaitMs,omitempty"`
	MaxBufferSize             *int64 `json:"maxBufferSize,omitempty"`
	MaxInFlightEvents         *int64 `json:"maxInFlightEvents,omitempty"`
	StreamBatchSize           *int64 `json:"streamBatchSize,omitempty"`
	FlushTransactionBatchSize *int64 `json:"flushTransactionBatchSize,omitempty"`
	LockTtlSeconds            *int64 `json:"lockTtlSeconds,omitempty"`
	LockRenewIntervalMs       *int64 `json:"lockRenewIntervalMs,omitempty"`
	OperationTimeoutMs        *int64 `json:"operationTimeoutMs,omitempty"`
	RetryMinMs                *int64 `json:"retryMinMs,omitempty"`
	RetryMaxMs                *int64 `json:"retryMaxMs,omitempty"`
	FlushAttemptLimit         *int64 `json:"flushAttemptLimit,omitempty"`
	PoisonRetries             *int64 `json:"poisonRetries,omitempty"`
	FullRefreshOnLeadership   *bool  `json:"fullRefreshOnLeadership,omitempty"`
}
type ResolvedOptions struct {
	DebounceMs, ThrottleMs, MaxWaitMs, MaxBufferSize, MaxInFlightEvents, StreamBatchSize, FlushTransactionBatchSize   int64
	LockTtlSeconds, LockRenewIntervalMs, OperationTimeoutMs, RetryMinMs, RetryMaxMs, FlushAttemptLimit, PoisonRetries int64
	FullRefreshOnLeadership                                                                                           bool
}
type NormalizedConfig struct {
	ViewName string
	Source   Source
	Lookups  []Lookup
	Options  ResolvedOptions
}

var outputPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func validOutput(s string) bool {
	return outputPattern.MatchString(s) && s != "_id" && !strings.HasPrefix(s, "_mv_")
}
func validCollection(s string) bool {
	return s != "" && utf8.ValidString(s) && !strings.ContainsAny(s, "\x00.$|") && s != "system" && !strings.HasPrefix(s, "_mv_")
}
func validPath(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, p := range strings.Split(s, ".") {
		if p == "" || strings.ContainsAny(p, "\x00$") || strings.HasPrefix(p, "_mv_") {
			return false
		}
		digits := true
		for _, r := range p {
			if r < '0' || r > '9' {
				digits = false
				break
			}
		}
		if digits {
			return false
		}
	}
	return true
}
func mappedOutputName(path string, mapping map[string]string) string {
	if name, ok := mapping[path]; ok {
		return name
	}
	return path
}

func normalizeFields(fields []string, mapping map[string]string) ([]string, map[string]string, error) {
	if len(fields) == 0 || len(fields) > 256 {
		return nil, nil, invalid("field count must be 1..256")
	}
	out := append([]string(nil), fields...)
	sort.Strings(out)
	seen := map[string]bool{}
	names := map[string]bool{}
	m := map[string]string{}
	for _, p := range out {
		if p == "_id" || !validPath(p) || seen[p] {
			return nil, nil, invalid("invalid or duplicate selected path")
		}
		seen[p] = true
		name := mappedOutputName(p, mapping)
		if !validOutput(name) || names[name] {
			return nil, nil, invalid("invalid or colliding output field")
		}
		names[name] = true
		if name != p {
			m[p] = name
		}
	}
	for k := range mapping {
		if !seen[k] {
			return nil, nil, invalid("mapping key is not selected")
		}
	}
	if len(m) == 0 {
		m = nil
	}
	return out, m, nil
}

// NormalizeConfigs performs pure validation of the whole set with no I/O.
func NormalizeConfigs(configs []Config) ([]NormalizedConfig, error) {
	if len(configs) == 0 {
		return nil, invalid("at least one view is required")
	}
	outputs := map[string]bool{}
	inputs := map[string]bool{}
	result := make([]NormalizedConfig, 0, len(configs))
	for _, c := range configs {
		if !validCollection(c.ViewName) || outputs[c.ViewName] {
			return nil, invalid("invalid or duplicate view name")
		}
		outputs[c.ViewName] = true
		if !validCollection(c.Source.Collection) {
			return nil, invalid("invalid source collection")
		}
		inputs[c.Source.Collection] = true
		fields, mapping, err := normalizeFields(c.Source.Fields, c.Source.FieldMapping)
		if err != nil {
			return nil, err
		}
		opts, err := resolveOptions(c.Options)
		if err != nil {
			return nil, err
		}
		n := NormalizedConfig{ViewName: c.ViewName, Source: Source{Collection: c.Source.Collection, Fields: fields, FieldMapping: mapping}, Lookups: make([]Lookup, 0, len(c.Lookups)), Options: opts}
		if len(c.Lookups) > 32 {
			return nil, invalid("too many lookups")
		}
		names := map[string]bool{}
		for _, p := range fields {
			name := mappedOutputName(p, mapping)
			names[name] = true
		}
		for _, l := range c.Lookups {
			if !validCollection(l.Collection) || l.Collection == c.Source.Collection || !validPath(l.LocalField) || !validOutput(l.As) || names[l.As] || (l.ForeignField != "" && l.ForeignField != "_id") {
				return nil, invalid("invalid lookup")
			}
			names[l.As] = true
			inputs[l.Collection] = true
			f, m, e := normalizeFields(l.Fields, l.FieldMapping)
			if e != nil {
				return nil, e
			}
			l.Fields = f
			l.FieldMapping = m
			l.ForeignField = "_id"
			n.Lookups = append(n.Lookups, l)
		}
		result = append(result, n)
	}
	for name := range outputs {
		if inputs[name] {
			return nil, invalid("output also used as input")
		}
	}
	return result, nil
}
func resolveOptions(p *Options) (ResolvedOptions, error) {
	if p == nil {
		p = &Options{}
	}
	get := func(p *int64, d int64) int64 {
		if p == nil {
			return d
		}
		return *p
	}
	o := ResolvedOptions{DebounceMs: get(p.DebounceMs, 200), ThrottleMs: get(p.ThrottleMs, 500), MaxBufferSize: get(p.MaxBufferSize, 10000), MaxInFlightEvents: get(p.MaxInFlightEvents, 1000), StreamBatchSize: get(p.StreamBatchSize, 1), FlushTransactionBatchSize: get(p.FlushTransactionBatchSize, 100), LockTtlSeconds: get(p.LockTtlSeconds, 60), LockRenewIntervalMs: get(p.LockRenewIntervalMs, 10000), OperationTimeoutMs: get(p.OperationTimeoutMs, 5000), RetryMinMs: get(p.RetryMinMs, 100), RetryMaxMs: get(p.RetryMaxMs, 10000), FlushAttemptLimit: get(p.FlushAttemptLimit, 5), PoisonRetries: get(p.PoisonRetries, 3), FullRefreshOnLeadership: true}
	o.MaxWaitMs = get(p.MaxWaitMs, max(2000, o.DebounceMs))
	if p.FullRefreshOnLeadership != nil {
		o.FullRefreshOnLeadership = *p.FullRefreshOnLeadership
	}
	// Validate TTL before multiplication to avoid overflow on arbitrary int64 inputs.
	if o.LockTtlSeconds < 10 || o.LockTtlSeconds > 86400 {
		return o, invalid("lockTtlSeconds out of range")
	}
	type optionBound struct {
		name            string
		value, min, max int64
	}
	for _, bound := range []optionBound{
		{"debounceMs", o.DebounceMs, 0, 86400000},
		{"throttleMs", o.ThrottleMs, 0, 86400000},
		{"maxWaitMs", o.MaxWaitMs, o.DebounceMs, 86400000},
		{"maxBufferSize", o.MaxBufferSize, 1, 100000},
		{"maxInFlightEvents", o.MaxInFlightEvents, 1, 100000},
		{"streamBatchSize", o.StreamBatchSize, 1, o.MaxInFlightEvents},
		{"flushTransactionBatchSize", o.FlushTransactionBatchSize, 1, 1000},
		{"lockRenewIntervalMs", o.LockRenewIntervalMs, 1000, o.LockTtlSeconds * 1000 / 3},
		{"operationTimeoutMs", o.OperationTimeoutMs, 100, o.LockTtlSeconds * 1000 / 3},
		{"retryMinMs", o.RetryMinMs, 1, o.RetryMaxMs},
		{"retryMaxMs", o.RetryMaxMs, o.RetryMinMs, 86400000},
		{"flushAttemptLimit", o.FlushAttemptLimit, 1, 1000},
		{"poisonRetries", o.PoisonRetries, 1, 1000},
	} {
		if bound.value < bound.min || bound.value > bound.max {
			return o, invalid(bound.name + " out of range")
		}
	}

	return o, nil
}
