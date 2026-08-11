package domain

import "errors"

var (
	ErrInvalidTransition  = errors.New("invalid state transition")
	ErrInvalidValue       = errors.New("invalid domain value")
	ErrInvalidSafeFailure = errors.New("invalid safe failure")
)

type ErrorKind string

const (
	ErrorInvalidTransition ErrorKind = "invalid_transition"
	ErrorInvalidValue      ErrorKind = "invalid_value"
	ErrorInvalidFailure    ErrorKind = "invalid_safe_failure"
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
	case ErrorInvalidTransition:
		return ErrInvalidTransition
	case ErrorInvalidValue:
		return ErrInvalidValue
	case ErrorInvalidFailure:
		return ErrInvalidSafeFailure
	default:
		return nil
	}
}

func invalidValue(_ string) error {
	return &Error{kind: ErrorInvalidValue}
}

func invalidTransition(_, _ string) error {
	return &Error{kind: ErrorInvalidTransition}
}
