package run

import "errors"

var (
	ErrInvalidCommand      = errors.New("invalid create command")
	ErrProfileNotFound     = errors.New("run profile not found")
	ErrInvalidProfile      = errors.New("invalid run profile")
	ErrIdempotencyConflict = errors.New("idempotency conflict")
	ErrOverloaded          = errors.New("run queue is full")
	ErrRunNotFound         = errors.New("run not found")
	ErrResultNotReady      = errors.New("run result is not ready")
	ErrResultInconsistent  = errors.New("run result is inconsistent")
)

type ErrorKind string

const (
	ErrorInvalidCommand      ErrorKind = "invalid_command"
	ErrorProfileNotFound     ErrorKind = "profile_not_found"
	ErrorInvalidProfile      ErrorKind = "invalid_profile"
	ErrorIdempotencyConflict ErrorKind = "idempotency_conflict"
	ErrorOverloaded          ErrorKind = "overloaded"
)

type Error struct {
	kind ErrorKind
}

func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	return string(e.kind)
}

func (e *Error) Kind() ErrorKind {
	if e == nil {
		return ""
	}
	return e.kind
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	switch e.kind {
	case ErrorInvalidCommand:
		return ErrInvalidCommand
	case ErrorProfileNotFound:
		return ErrProfileNotFound
	case ErrorInvalidProfile:
		return ErrInvalidProfile
	case ErrorIdempotencyConflict:
		return ErrIdempotencyConflict
	case ErrorOverloaded:
		return ErrOverloaded
	default:
		return nil
	}
}

func typedError(kind ErrorKind) error { return &Error{kind: kind} }
