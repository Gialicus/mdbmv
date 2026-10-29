package mdbmv

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"unicode/utf8"
)

// CanonicalJSON returns independent canonical fingerprint bytes, excluding options.
func (c NormalizedConfig) CanonicalJSON() []byte {
	source := map[string]any{"collection": c.Source.Collection, "fields": c.Source.Fields, "fieldMapping": c.Source.FieldMapping}
	lookups := make([]any, 0, len(c.Lookups))
	for _, l := range c.Lookups {
		lookups = append(lookups, map[string]any{"as": l.As, "collection": l.Collection, "fieldMapping": l.FieldMapping, "fields": l.Fields, "localField": l.LocalField})
	}
	return appendCanonical(nil, map[string]any{"fpVersion": 2, "viewName": c.ViewName, "source": source, "lookups": lookups})
}
func (c NormalizedConfig) Fingerprint() string {
	h := sha256.Sum256(c.CanonicalJSON())
	return hex.EncodeToString(h[:])
}
func appendCanonical(dst []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(dst, "null"...)
	case int:
		return append(dst, strconv.Itoa(x)...)
	case string:
		dst = append(dst, '"')
		for _, r := range x {
			switch r {
			case '"', '\\':
				dst = append(dst, '\\', byte(r))
			case '\b':
				dst = append(dst, `\b`...)
			case '\t':
				dst = append(dst, `\t`...)
			case '\n':
				dst = append(dst, `\n`...)
			case '\f':
				dst = append(dst, `\f`...)
			case '\r':
				dst = append(dst, `\r`...)
			default:
				if r < 32 {
					dst = append(dst, fmt.Sprintf(`\u%04x`, r)...)
				} else {
					dst = utf8.AppendRune(dst, r)
				}
			}
		}
		return append(dst, '"')
	case []string:
		a := make([]any, len(x))
		for i, s := range x {
			a[i] = s
		}
		return appendCanonical(dst, a)
	case []any:
		dst = append(dst, '[')
		for i, w := range x {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendCanonical(dst, w)
		}
		return append(dst, ']')
	case map[string]string:
		if x == nil {
			return append(dst, "null"...)
		}
		m := map[string]any{}
		for k, w := range x {
			m[k] = w
		}
		return appendCanonical(dst, m)
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		dst = append(dst, '{')
		for i, k := range keys {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendCanonical(dst, k)
			dst = append(dst, ':')
			dst = appendCanonical(dst, x[k])
		}
		return append(dst, '}')
	default:
		panic("unsupported canonical value")
	}
}
