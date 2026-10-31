package mdbmv

import "errors"

// ErrorCode is a stable public classification, independent of diagnostic text.
type ErrorCode string

const InvalidConfig ErrorCode = "InvalidConfig"

const (
	UnsupportedMongoDBVersion ErrorCode = "UnsupportedMongoDBVersion"
	UnsupportedDeployment     ErrorCode = "UnsupportedDeployment"
	SetupFailed               ErrorCode = "SetupFailed"
	IndexConflict             ErrorCode = "IndexConflict"
	ConfigMismatch            ErrorCode = "ConfigMismatch"
	StateMismatch             ErrorCode = "StateMismatch"
)

// Error exposes a stable code and preserves an optional structured cause.
type Error struct {
	Code    ErrorCode
	Message string
	Cause   error
}

func (e *Error) Error() string     { return string(e.Code) + ": " + e.Message }
func (e *Error) Unwrap() error     { return e.Cause }
func invalid(message string) error { return &Error{Code: InvalidConfig, Message: message} }

const (
	NotRunning               ErrorCode = "NotRunning"
	RefreshFailed            ErrorCode = "RefreshFailed"
	NotLeader                ErrorCode = "NotLeader"
	LeaseLost                ErrorCode = "LeaseLost"
	BrokenView               ErrorCode = "BrokenView"
	RefreshRequired          ErrorCode = "RefreshRequired"
	SourceAlreadyRunning     ErrorCode = "SourceAlreadyRunning"
	ObservedNamespaceChanged ErrorCode = "ObservedNamespaceChanged"
	MalformedChangeEvent     ErrorCode = "MalformedChangeEvent"
	UnsupportedChangeEvent   ErrorCode = "UnsupportedChangeEvent"
)

func errorCode(err error) ErrorCode {
	var public *Error
	if errors.As(err, &public) {
		return public.Code
	}
	return ""
}

const (
	AlreadyStarted        ErrorCode = "AlreadyStarted"
	UnknownView           ErrorCode = "UnknownView"
	ShuttingDown          ErrorCode = "ShuttingDown"
	ShutdownFlushFailed   ErrorCode = "ShutdownFlushFailed"
	ShutdownCleanupFailed ErrorCode = "ShutdownCleanupFailed"
)
