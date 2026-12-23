package postgres

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// storageError keeps the application sentinel for errors.Is and adds a coarse
// cause that is safe to log. Driver messages can contain row values or
// connection details, so they are never part of the text.
type storageError struct {
	sentinel error
	code     string
}

func storageFailure(sentinel, cause error) error {
	return &storageError{sentinel: sentinel, code: storageCauseCode(cause)}
}

func (e *storageError) Error() string    { return e.sentinel.Error() + " (" + e.code + ")" }
func (e *storageError) Unwrap() error    { return e.sentinel }
func (e *storageError) SafeCode() string { return e.code }

func storageCauseCode(cause error) string {
	var postgresError *pgconn.PgError
	var connectError *pgconn.ConnectError
	var networkError net.Error
	switch {
	case cause == nil:
		return "unexpected_row_state"
	case errors.As(cause, &postgresError):
		return "sqlstate_" + strings.ToLower(postgresError.Code)
	case errors.Is(cause, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(cause, context.Canceled):
		return "cancelled"
	case errors.As(cause, &connectError), errors.As(cause, &networkError),
		errors.Is(cause, io.EOF), errors.Is(cause, io.ErrUnexpectedEOF), errors.Is(cause, net.ErrClosed):
		return "connection_unavailable"
	default:
		return "unclassified"
	}
}
