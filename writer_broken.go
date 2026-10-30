package mdbmv

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (w *Writer) brokenError() error {
	return setupError(BrokenView, "writer has a known safety failure; repair and restart required", w.brokenCause)
}

// Detection is sticky locally, including when the shared lease cannot be
// changed. A contender with no owned tenure never modifies another holder.
func (w *Writer) rejectIncompatible(ctx context.Context, cause error) {
	var public *Error
	if !errors.As(cause, &public) {
		return
	}
	switch public.Code {
	case ConfigMismatch, StateMismatch, IndexConflict, UnsupportedDeployment, UnsupportedMongoDBVersion, BrokenView, ObservedNamespaceChanged, MalformedChangeEvent, UnsupportedChangeEvent:
	default:
		return
	}
	w.brokenCause = cause
	tenure := w.current
	if tenure == nil || tenure.lost {
		return
	}
	defer tenure.revoke()
	for attempt := int64(0); attempt < w.config.Options.FlushAttemptLimit; attempt++ {
		err := tenure.transaction(ctx, func(ctx context.Context) error {
			set := bson.D{{Key: "broken", Value: true}, {Key: "brokenReason", Value: literal(string(public.Code))}, {Key: "needsRefresh", Value: true}, {Key: "holderReady", Value: false}, {Key: "updatedAt", Value: "$$NOW"}}
			result, err := w.store.db.Collection(leasesCollection).UpdateOne(ctx, tenure.filter(false), mongo.Pipeline{bson.D{{Key: "$set", Value: set}}}, options.UpdateOne().SetCollation(binaryCollation()))
			if err != nil {
				return err
			}
			if result.MatchedCount != 1 {
				return tenure.lostError()
			}
			return nil
		})
		if err == nil {
			_ = tenure.updateLease(ctx, false, releaseUpdate())
			return
		}
		if tenure.lost || !hasLabel(err, "TransientTransactionError") {
			return
		}
		if attempt+1 < w.config.Options.FlushAttemptLimit {
			if writerBackoff(ctx, w.config.Options, attempt) != nil {
				return
			}
		}
	}
}
