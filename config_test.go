package mdbmv_test

import (
	"fmt"
	"mdbmv"
	"testing"
)

func TestCanonicalBaseline(t *testing.T) {
	c, e := mdbmv.ParseConfigs([]byte(`[{"viewName":"orders_mv","source":{"collection":"orders","fields":["status","customerId","total"]},"lookups":[{"collection":"customers","localField":"customerId","as":"customer","fields":["name","email"]}]}]`))
	if e != nil {
		t.Fatal(e)
	}
	if got := c[0].Fingerprint(); got != "7fe4a1cbe54242514a586cb6678cafcc421d8869520e3a465793454b3b63b393" {
		t.Fatal(got)
	}
}

func TestAppendixCanonicalFixtures(t *testing.T) {
	for _, tt := range []struct{ input, canonical, digest string }{
		{`[{"viewName":"unicode_mv","source":{"collection":"café","fields":["𐀀",""],"fieldMapping":{"𐀀":"astral","":"bmp"}}}]`, `{"fpVersion":2,"lookups":[],"source":{"collection":"café","fieldMapping":{"":"bmp","𐀀":"astral"},"fields":["","𐀀"]},"viewName":"unicode_mv"}`, "9f1365e7fd3cafe8600e00f192122ea453be8f73ab02cc9d3e9d6c9da3864d33"},
		{`[{"viewName":"escape_mv","source":{"collection":"slash/name","fields":["a\tb"],"fieldMapping":{"a\tb":"tab"}}}]`, `{"fpVersion":2,"lookups":[],"source":{"collection":"slash/name","fieldMapping":{"a\tb":"tab"},"fields":["a\tb"]},"viewName":"escape_mv"}`, "29a5511241dddc63a87b7e6ffe347301ef04dbe72e61ca5b5331e962fa55e17f"},
	} {
		c, e := mdbmv.ParseConfigs([]byte(tt.input))
		if e != nil {
			t.Fatal(e)
		}
		if string(c[0].CanonicalJSON()) != tt.canonical {
			t.Fatalf("canonical: %s", c[0].CanonicalJSON())
		}
		if c[0].Fingerprint() != tt.digest {
			t.Fatal(c[0].Fingerprint())
		}
	}
}
func TestRejectInvalidConfigurations(t *testing.T) {
	for _, input := range []string{
		`null`, `[]`, `[null]`, `[{}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"lookups":null}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"options":null}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"options":{"debounceMs":true}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"options":{"debounceMs":1.5}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"options":{"debounceMs":"1"}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"options":{"disableLock":true}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"options":{"maxBufferSize":0}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"options":{"debounceMs":3000,"maxWaitMs":2000}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"options":{"lockTtlSeconds":10}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"options":{"maxInFlightEvents":1,"streamBatchSize":2}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"options":{"retryMinMs":300,"retryMaxMs":200}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"],"fieldMapping":{"z":"a"}}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x","x"]}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["a.0"]}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["a.b"]}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["_id"]}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["_mv_a"]}}]`,
		`[{"viewName":"v|x","source":{"collection":"s","fields":["x"]}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["\ud800"],"fieldMapping":{"\ud800":"x"}}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"],"fieldMapping":{"\udc00":"x"}}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"lookups":[{"collection":"s","localField":"x","as":"j","fields":["x"]}]}]`,
		`[{"viewName":"v","source":{"collection":"v","fields":["x"]}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]}},{"viewName":"v","source":{"collection":"q","fields":["x"]}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]}},{"viewName":"s","source":{"collection":"q","fields":["x"]}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"lookups":[{"collection":"j","localField":"x","as":"x","fields":["y"]}]}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"lookups":[{"collection":"j","localField":"x","foreignField":"","as":"j","fields":["y"]}]}]`,
		`[{"ViewName":"v","source":{"collection":"s","fields":["x"]}}]`,
	} {
		t.Run(input, func(t *testing.T) {
			_, e := mdbmv.ParseConfigs([]byte(input))
			if e == nil {
				t.Fatal("accepted invalid config")
			}
			if e, ok := e.(*mdbmv.Error); !ok || e.Code != mdbmv.InvalidConfig {
				t.Fatalf("wrong error %v", e)
			}
		})
	}
}

func TestNormalizationEquivalenceAndIndependentCopies(t *testing.T) {
	inputs := []string{
		`[{"viewName":"v","source":{"collection":"s","fields":["b","a"]}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["a","b"],"fieldMapping":null},"options":{"throttleMs":0}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["b","a"],"fieldMapping":{}}}]`,
		`[{"viewName":"v","source":{"collection":"s","fields":["a","b"],"fieldMapping":{"a":"a"}}}]`,
	}
	var fingerprint string
	for _, input := range inputs {
		c, e := mdbmv.ParseConfigs([]byte(input))
		if e != nil {
			t.Fatal(e)
		}
		if fingerprint == "" {
			fingerprint = c[0].Fingerprint()
		}
		if c[0].Fingerprint() != fingerprint {
			t.Fatal("normalization changed fingerprint")
		}
	}
	debounce := int64(4000)
	in := []mdbmv.Config{{ViewName: "v", Source: mdbmv.Source{Collection: "s", Fields: []string{"b", "a"}, FieldMapping: map[string]string{"a": "renamed"}}, Options: &mdbmv.Options{DebounceMs: &debounce}, Lookups: []mdbmv.Lookup{{Collection: "j", LocalField: "a", As: "join", Fields: []string{"x"}, FieldMapping: map[string]string{"x": "value"}}}}}
	c, e := mdbmv.NormalizeConfigs(in)
	if e != nil {
		t.Fatal(e)
	}
	before := c[0].Fingerprint()
	in[0].Source.Fields[0] = "changed"
	in[0].Source.FieldMapping["a"] = "changed"
	in[0].Lookups[0].Fields[0] = "changed"
	in[0].Lookups[0].FieldMapping["x"] = "changed"
	debounce = 1
	if c[0].Fingerprint() != before || c[0].Options.DebounceMs != 4000 || c[0].Options.MaxWaitMs != 4000 {
		t.Fatal("caller mutation escaped or dynamic maxWait incorrect")
	}
	bytes := c[0].CanonicalJSON()
	bytes[0] = 'x'
	if c[0].CanonicalJSON()[0] != '{' {
		t.Fatal("returned bytes aliased")
	}
}
func TestLookupsPreserveOrderAndScopedNames(t *testing.T) {
	c, e := mdbmv.ParseConfigs([]byte(`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"lookups":[{"collection":"j","localField":"a","as":"buyer","fields":["name"]},{"collection":"j","localField":"b","as":"seller","fields":["name"]}]}]`))
	if e != nil {
		t.Fatal(e)
	}
	before := c[0].Fingerprint()
	c[0].Lookups[0], c[0].Lookups[1] = c[0].Lookups[1], c[0].Lookups[0]
	if c[0].Fingerprint() == before {
		t.Fatal("lookup order ignored")
	}
	before = c[0].Fingerprint()
	c[0].Lookups[0].LocalField = "changed"
	if c[0].Fingerprint() == before {
		t.Fatal("localField ignored")
	}
	before = c[0].Fingerprint()
	c[0].Lookups[0].FieldMapping = map[string]string{"name": "renamed"}
	if c[0].Fingerprint() == before {
		t.Fatal("mapped field ignored")
	}
}
func TestStrictUnicodeAndCanonicalEscaping(t *testing.T) {
	invalid := append([]byte(`[{"viewName":"v","source":{"collection":"`), 255)
	invalid = append(invalid, []byte(`","fields":["x"]}}]`)...)
	if _, e := mdbmv.ParseConfigs(invalid); e == nil {
		t.Fatal("invalid UTF-8 accepted")
	}
	for _, collection := range []string{`\ud800`, `\udc00`, `\ud800\u0041`} {
		input := `[{"viewName":"v","source":{"collection":"` + collection + `","fields":["x"]}}]`
		if _, e := mdbmv.ParseConfigs([]byte(input)); e == nil {
			t.Fatal("unpaired surrogate accepted")
		}
	}
	c, e := mdbmv.ParseConfigs([]byte(`[{"viewName":"v","source":{"collection":"\ud800\udc00","fields":["x"]}}]`))
	if e != nil {
		t.Fatal(e)
	}
	if c[0].Source.Collection != "𐀀" {
		t.Fatal("valid surrogate pair lost")
	}
	in := []mdbmv.Config{{ViewName: "v", Source: mdbmv.Source{Collection: "a\"\\\b\t\n\f\r\x01\u2028\u2029/", Fields: []string{"x"}}}}
	c, e = mdbmv.NormalizeConfigs(in)
	if e != nil {
		t.Fatal(e)
	}
	expected := "{\"fpVersion\":2,\"lookups\":[],\"source\":{\"collection\":\"a\\\"\\\\\\b\\t\\n\\f\\r\\u0001\u2028\u2029/\",\"fieldMapping\":null,\"fields\":[\"x\"]},\"viewName\":\"v\"}"
	if string(c[0].CanonicalJSON()) != expected {
		t.Fatalf("wrong escaping: %q", c[0].CanonicalJSON())
	}
}
func TestMathematicalIntegerOptionsAndDefaults(t *testing.T) {
	c, e := mdbmv.ParseConfigs([]byte(`[{"viewName":"v","source":{"collection":"s","fields":["x"]},"options":{"debounceMs":3e3,"throttleMs":0.0,"fullRefreshOnLeadership":false}}]`))
	if e != nil {
		t.Fatal(e)
	}
	o := c[0].Options
	if o.DebounceMs != 3000 || o.MaxWaitMs != 3000 || o.ThrottleMs != 0 || o.FullRefreshOnLeadership || o.MaxBufferSize != 10000 || o.MaxInFlightEvents != 1000 || o.StreamBatchSize != 1 || o.FlushTransactionBatchSize != 100 || o.LockTtlSeconds != 60 || o.LockRenewIntervalMs != 10000 || o.OperationTimeoutMs != 5000 || o.RetryMinMs != 100 || o.RetryMaxMs != 10000 || o.FlushAttemptLimit != 5 || o.PoisonRetries != 3 {
		t.Fatalf("wrong resolved options %+v", o)
	}
}

func TestConfiguredFieldAndLookupLimits(t *testing.T) {
	for _, count := range []int{256, 257} {
		fields := make([]string, count)
		for i := range fields {
			fields[i] = fmt.Sprintf("f%d", i)
		}
		_, err := mdbmv.NormalizeConfigs([]mdbmv.Config{{ViewName: "v", Source: mdbmv.Source{Collection: "s", Fields: fields}}})
		if (err != nil) != (count > 256) {
			t.Fatalf("field count %d: %v", count, err)
		}
	}
	for _, count := range []int{32, 33} {
		lookups := make([]mdbmv.Lookup, count)
		for i := range lookups {
			lookups[i] = mdbmv.Lookup{Collection: "j", LocalField: "x", As: fmt.Sprintf("join%d", i), Fields: []string{"name"}}
		}
		_, err := mdbmv.NormalizeConfigs([]mdbmv.Config{{ViewName: "v", Source: mdbmv.Source{Collection: "s", Fields: []string{"x"}}, Lookups: lookups}})
		if (err != nil) != (count > 32) {
			t.Fatalf("lookup count %d: %v", count, err)
		}
	}
}
