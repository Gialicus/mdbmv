package mdbmv

import (
	"errors"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestSourceEventPolicyDoesNotAcknowledgeUnsafeEvents(t *testing.T) {
	tests := []struct {
		name  string
		event bson.D
		code  ErrorCode
	}{
		{"drop", bson.D{{Key: "operationType", Value: "drop"}}, ObservedNamespaceChanged},
		{"rename", bson.D{{Key: "operationType", Value: "rename"}}, ObservedNamespaceChanged},
		{"invalidate", bson.D{{Key: "operationType", Value: "invalidate"}}, ObservedNamespaceChanged},
		{"unknown", bson.D{{Key: "operationType", Value: "mystery"}}, UnsupportedChangeEvent},
		{"missing operation", bson.D{}, MalformedChangeEvent},
		{"missing identity", bson.D{{Key: "operationType", Value: "update"}, {Key: "_id", Value: bson.D{}}, {Key: "clusterTime", Value: bson.Timestamp{T: 1}}}, MalformedChangeEvent},
		{"missing causal time", bson.D{{Key: "operationType", Value: "delete"}, {Key: "_id", Value: bson.D{}}, {Key: "documentKey", Value: bson.D{{Key: "_id", Value: nil}}}}, MalformedChangeEvent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := bson.Marshal(tt.event)
			if err != nil {
				t.Fatal(err)
			}
			_, _, _, err = parseSourceEvent(raw)
			var public *Error
			if !errors.As(err, &public) || public.Code != tt.code {
				t.Fatalf("want %s, got %v", tt.code, err)
			}
		})
	}
	raw, _ := bson.Marshal(bson.D{{Key: "operationType", Value: "insert"}, {Key: "_id", Value: bson.D{{Key: "opaque", Value: "$not_a_token_format"}}}, {Key: "clusterTime", Value: bson.Timestamp{T: 3, I: 7}}, {Key: "documentKey", Value: bson.D{{Key: "_id", Value: nil}}}})
	id, token, ts, err := parseSourceEvent(raw)
	if err != nil || id.Type != bson.TypeNull || ts != (bson.Timestamp{T: 3, I: 7}) || token.Lookup("opaque").StringValue() != "$not_a_token_format" {
		t.Fatalf("valid null ID/token corrupted: %v", err)
	}
}
func TestSourceClassificationUsesLabelsAndStableCodes(t *testing.T) {
	tests := []struct {
		code   int32
		labels []string
		want   ErrorCode
	}{
		{286, nil, RefreshRequired}, {280, nil, StateMismatch}, {260, nil, StateMismatch},
		{13, nil, StateMismatch}, {26, nil, ObservedNamespaceChanged},
		{91, nil, ""}, {50, nil, ""}, {123456, nil, ""},
		{13, []string{"TransientTransactionError"}, ""},
		{286, []string{"UnknownTransactionCommitResult"}, ""},
	}
	for _, tt := range tests {
		original := mongo.CommandError{Code: tt.code, Labels: tt.labels}
		got := classifySourceError(original)
		var public *Error
		if tt.want == "" {
			if errors.As(got, &public) {
				t.Errorf("%d labels %v: infrastructure classified %v", tt.code, tt.labels, got)
			}
		} else if !errors.As(got, &public) || public.Code != tt.want {
			t.Errorf("%d: got %v, want %s", tt.code, got, tt.want)
		}
	}
}
