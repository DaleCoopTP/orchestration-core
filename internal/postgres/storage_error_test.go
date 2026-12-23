package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestStorageFailureKeepsSentinelAndHidesDriverText(t *testing.T) {
	for _, test := range []struct {
		cause error
		want  string
	}{
		{&pgconn.PgError{Code: "57P01", Message: "secret-row-value"}, "sqlstate_57p01"},
		{fmt.Errorf("secret-row-value: %w", context.DeadlineExceeded), "timeout"},
		{context.Canceled, "cancelled"},
		{io.ErrUnexpectedEOF, "connection_unavailable"},
		{errors.New("secret-row-value"), "unclassified"},
		{nil, "unexpected_row_state"},
	} {
		err := storageFailure(queue.ErrStorage, test.cause)
		var coded interface{ SafeCode() string }
		if !errors.Is(err, queue.ErrStorage) || !errors.As(err, &coded) || coded.SafeCode() != test.want {
			t.Fatalf("storageFailure(%v) = %v, want code %s", test.cause, err, test.want)
		}
		if strings.Contains(err.Error(), "secret-row-value") {
			t.Fatalf("driver text leaked: %v", err)
		}
	}
}
