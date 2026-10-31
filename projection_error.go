package mdbmv

import (
	"errors"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

// Only known projection value-type errors are candidates for poison isolation.
// Generic command, server, state, and transport failures stay unattributed.
func classifyProjectionError(err error) error {
	if err == nil || hasLabel(err, "TransientTransactionError") || hasLabel(err, "UnknownTransactionCommitResult") || mongo.IsNetworkError(err) || mongo.IsTimeout(err) {
		return err
	}
	var server mongo.ServerError
	if errors.As(err, &server) && server.HasErrorCode(17124) {
		return &documentFailure{class: "UnknownDocument", cause: err}
	}
	return classifySourceError(err)
}

// Oversize or malformed internal requests are profile/state defects, never
// evidence that an arbitrary source identity is poisonous.
func classifyInternalError(err error) error {
	if err == nil || hasLabel(err, "TransientTransactionError") || hasLabel(err, "UnknownTransactionCommitResult") || mongo.IsNetworkError(err) || mongo.IsTimeout(err) {
		return err
	}
	var server mongo.ServerError
	if errors.As(err, &server) && server.HasErrorCode(10334) {
		return setupError(StateMismatch, "internal BSON request exceeds server limit", err)
	}
	return classifySourceError(err)
}
