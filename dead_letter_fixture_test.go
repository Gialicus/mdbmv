package mdbmv

import (
	"go.mongodb.org/mongo-driver/v2/bson"
	"testing"
)

// The user-confirmed Appendix B seam checks exact BSON identity independently
// of which server failures can safely be attributed to a source document.
func TestFailureEpisodeAppendixB(t *testing.T) {
	oid, _ := bson.ObjectIDFromHex("000000000000000000000001")
	fixtures := []struct {
		id      any
		episode string
	}{
		{oid, "415734d5f36db385e74054d72a5fc327eabcfbf6a1efe20d3bb8e5c498d7c1c6"},
		{int32(1), "711854b7fdbd49e439a7306497f3b2ab05c253183a68b3558dbd87151ab72322"},
		{int64(1), "d12b9391b26bafc75ae13c62822d2f510f2db22580745ff66030d71b8624e522"},
		{"1", "4785d2c623a4e355140005617ffb8eac9c0b1f6e460bd31154aad0e2cf55b4b2"},
		{nil, "777ca3d5f72de447ce8ed93735e0a55de58f9de81938705a7a65da53abdba84f"},
	}
	for _, f := range fixtures {
		value := f.id
		if value == nil {
			value = bson.Null{}
		}
		kind, body, err := bson.MarshalValue(value)
		if err != nil {
			t.Fatal(err)
		}
		if got := failureEpisode("orders_mv", "orders", bson.RawValue{Type: kind, Value: body}, "UnknownDocument"); got != f.episode {
			t.Fatalf("%v: got %s, want %s", f.id, got, f.episode)
		}
	}
}
