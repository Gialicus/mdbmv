package mdbmv

import (
	"context"
	"errors"
)

// A known safety failure cannot be replaced by concurrent infrastructure or
// cancellation errors. History loss likewise takes precedence over a reopen
// that would otherwise retry the same expired positions.
func processingFailurePriority(err error) int {
	if err == nil || errors.Is(err, errViewDrained) {
		return 0
	}
	if errors.Is(err, errGuardExhausted) {
		return 3
	}
	var public *Error
	if errors.As(classifySourceError(err), &public) {
		if public.Code == RefreshRequired {
			return 2
		}
		if public.Code != SetupFailed {
			return 3
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return 0
	}
	return 1
}

func preferProcessingFailure(current, next error) error {
	if current == nil || processingFailurePriority(next) > processingFailurePriority(current) {
		return next
	}
	return current
}
