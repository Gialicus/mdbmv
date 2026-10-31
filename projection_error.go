package mdbmv

import (
	"errors"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

// Retry labels and transport failures take precedence over operation origin.
func retryPrecedence(err error) bool {
	return err == nil || hasLabel(err, "TransientTransactionError") || hasLabel(err, "UnknownTransactionCommitResult") || mongo.IsNetworkError(err) || mongo.IsTimeout(err)
}

// Oversize or malformed internal requests are profile/state defects, never
// evidence that an arbitrary source identity is poisonous.
func classifyInternalError(err error) error {
	if retryPrecedence(err) {
		return err
	}
	var server mongo.ServerError
	if errors.As(err, &server) && server.HasErrorCode(10334) {
		return setupError(StateMismatch, "internal BSON request exceeds server limit", err)
	}
	return classifySourceError(err)
}
