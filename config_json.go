package mdbmv

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"unicode/utf8"
)

// ParseConfigs accepts the logical JSON shape and rejects unknown fields, nulls
// outside fieldMapping, malformed Unicode, and nonintegral numeric options.
func ParseConfigs(data []byte) ([]NormalizedConfig, error) {
	if !utf8.Valid(data) {
		return nil, invalid("invalid UTF-8")
	}
	if err := validateEscapes(data); err != nil {
		return nil, err
	}
	var raw any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&raw); err != nil {
		return nil, invalid(err.Error())
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, invalid("trailing JSON")
	}
	if err := validateShape(raw, "configs"); err != nil {
		return nil, err
	}
	if err := validateNulls(raw, ""); err != nil {
		return nil, err
	}
	// Mathematical integers such as 1e3 and 1.0 are permitted by the contract.
	raw = normalizeNumbers(raw)
	cleaned, err := json.Marshal(raw)
	if err != nil {
		return nil, invalid(err.Error())
	}
	var configs []Config
	strict := json.NewDecoder(bytes.NewReader(cleaned))
	strict.DisallowUnknownFields()
	if err := strict.Decode(&configs); err != nil {
		return nil, invalid(err.Error())
	}
	return NormalizeConfigs(configs)
}

// validateShape enforces case-sensitive logical names before Go struct decoding.
func validateShape(v any, kind string) error {
	if kind == "configs" || kind == "lookups" {
		a, ok := v.([]any)
		if !ok {
			return invalid("expected array for " + kind)
		}
		child := "config"
		if kind == "lookups" {
			child = "lookup"
		}
		for _, w := range a {
			if err := validateShape(w, child); err != nil {
				return err
			}
		}
		return nil
	}
	m, ok := v.(map[string]any)
	if !ok {
		return invalid("expected object for " + kind)
	}
	allowed := map[string]string{}
	switch kind {
	case "config":
		allowed = map[string]string{"viewName": "", "source": "source", "lookups": "lookups", "options": "options"}
	case "source":
		allowed = map[string]string{"collection": "", "fields": "", "fieldMapping": ""}
	case "lookup":
		allowed = map[string]string{"collection": "", "fields": "", "fieldMapping": "", "localField": "", "foreignField": "", "as": ""}
	case "options":
		for _, key := range []string{"debounceMs", "throttleMs", "maxWaitMs", "maxBufferSize", "maxInFlightEvents", "streamBatchSize", "flushTransactionBatchSize", "lockTtlSeconds", "lockRenewIntervalMs", "operationTimeoutMs", "retryMinMs", "retryMaxMs", "flushAttemptLimit", "poisonRetries", "fullRefreshOnLeadership"} {
			allowed[key] = ""
		}
	}
	for k, w := range m {
		child, known := allowed[k]
		if !known {
			return invalid("unknown property: " + k)
		}
		if k == "foreignField" && w != "_id" {
			return invalid("foreignField must be _id")
		}
		if child != "" {
			if err := validateShape(w, child); err != nil {
				return err
			}
		}
	}
	return nil
}
func validateNulls(v any, key string) error {
	if v == nil && key != "fieldMapping" {
		return invalid("null is not allowed for " + key)
	}
	switch x := v.(type) {
	case map[string]any:
		for k, w := range x {
			if err := validateNulls(w, k); err != nil {
				return err
			}
		}
	case []any:
		for _, w := range x {
			if err := validateNulls(w, ""); err != nil {
				return err
			}
		}
	}
	return nil
}
func normalizeNumbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		if r, ok := new(big.Rat).SetString(string(x)); ok && r.IsInt() {
			return json.Number(r.Num().String())
		}
	case map[string]any:
		for k, w := range x {
			x[k] = normalizeNumbers(w)
		}
	case []any:
		for i, w := range x {
			x[i] = normalizeNumbers(w)
		}
	}
	return v
}

// encoding/json replaces unmatched UTF-16 surrogates, so inspect escapes first.
func validateEscapes(data []byte) error {
	in := false
	for i := 0; i < len(data); i++ {
		if data[i] == '"' {
			in = !in
			continue
		}
		if !in || data[i] != '\\' {
			continue
		}
		i++
		if i >= len(data) {
			break
		}
		if data[i] != 'u' {
			continue
		}
		if i+4 >= len(data) {
			break
		}
		var u uint16
		if _, e := fmt.Sscanf(string(data[i+1:i+5]), "%04x", &u); e != nil {
			continue
		}
		i += 4
		if u >= 0xd800 && u <= 0xdbff {
			if i+6 >= len(data) || data[i+1] != '\\' || data[i+2] != 'u' {
				return invalid("unpaired surrogate")
			}
			var low uint16
			if _, e := fmt.Sscanf(string(data[i+3:i+7]), "%04x", &low); e != nil || low < 0xdc00 || low > 0xdfff {
				return invalid("unpaired surrogate")
			}
			i += 6
		} else if u >= 0xdc00 && u <= 0xdfff {
			return invalid("unpaired surrogate")
		}
	}
	return nil
}
