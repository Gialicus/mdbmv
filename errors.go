package mdbmv

// ErrorCode is a stable public classification, independent of diagnostic text.
type ErrorCode string

const InvalidConfig ErrorCode = "InvalidConfig"

// Error exposes a stable code and preserves an optional structured cause.
type Error struct {
	Code    ErrorCode
	Message string
	Cause   error
}

func (e *Error) Error() string     { return string(e.Code) + ": " + e.Message }
func (e *Error) Unwrap() error     { return e.Cause }
func invalid(message string) error { return &Error{Code: InvalidConfig, Message: message} }
