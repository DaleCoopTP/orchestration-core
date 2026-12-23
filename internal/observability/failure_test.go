package observability

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

type codedError struct{ code string }

func (codedError) Error() string      { return "synthetic-secret" }
func (e codedError) SafeCode() string { return e.code }

func TestReportFailureLogsCauseCodeWithoutErrorText(t *testing.T) {
	for _, test := range []struct {
		err  error
		want string
	}{
		{codedError{"sqlstate_57p01"}, `"safe_code":"sqlstate_57p01"`},
		{codedError{"connection_unavailable"}, `"safe_code":"connection_unavailable"`},
		{codedError{"synthetic-secret"}, `"safe_code":"unknown"`},
		{errors.New("synthetic-secret"), `"safe_code":"operational_error"`},
	} {
		var output bytes.Buffer
		NewLogger(slog.New(slog.NewJSONHandler(&output, nil)), "worker", "dialogue").ReportFailure(context.Background(), "task_claim", test.err)
		if !strings.Contains(output.String(), test.want) || !strings.Contains(output.String(), `"operation":"task_claim"`) || strings.Contains(output.String(), "synthetic-secret") {
			t.Fatalf("log = %s, want %s", output.String(), test.want)
		}
	}
}
