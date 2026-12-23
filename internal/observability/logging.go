package observability

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
)

type Logger struct {
	logger  *slog.Logger
	process string
	role    string
}

func NewLogger(logger *slog.Logger, process, role string) Logger {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return Logger{logger: logger, process: process, role: role}
}

func (l Logger) Operation(ctx context.Context, level slog.Level, operation, outcome, requestID, safeStage, safeCode string) {
	if operation != "http_request" && operation != "queue_sampler" && operation != "lifecycle" && !validBackgroundOperation(operation) {
		operation = "unknown"
	}
	if !validOutcome(outcome) && !validStatusClass(outcome) {
		outcome = "unknown"
	}
	if safeStage != "validation" && safeStage != "dialogue" && safeStage != "judge" && safeStage != "queue" && safeStage != "finalization" {
		safeStage = ""
	}
	if safeCode != "" && !validSafeCode(safeCode) {
		safeCode = "unknown"
	}
	attrs := []slog.Attr{slog.String("process", l.process), slog.String("operation", operation), slog.String("outcome", outcome)}
	if l.role != "" {
		attrs = append(attrs, slog.String("role", l.role))
	}
	if validCorrelation(requestID) {
		attrs = append(attrs, slog.String("request_id", requestID))
	}
	if safeStage != "" {
		attrs = append(attrs, slog.String("safe_stage", safeStage))
	}
	if safeCode != "" {
		attrs = append(attrs, slog.String("safe_code", safeCode))
	}
	l.logger.LogAttrs(ctx, level, "operation", attrs...)
}

// ReportFailure records a failed background operation that the process survives.
// Only a coarse code supplied by the error itself is logged, never its text.
func (l Logger) ReportFailure(ctx context.Context, operation string, err error) {
	code := "operational_error"
	var coded interface{ SafeCode() string }
	if errors.As(err, &coded) {
		code = coded.SafeCode()
	}
	l.Operation(ctx, slog.LevelWarn, operation, "failed", "", "", code)
}

func validBackgroundOperation(value string) bool {
	switch value {
	case "task_claim", "task_heartbeat", "task_handler", "task_release", "lease_reaper", "finalization_scan", "finalization":
		return true
	default:
		return false
	}
}

func validSafeCode(value string) bool {
	switch value {
	case "database_unavailable", "operational_error", "timeout", "cancelled", "connection_unavailable", "unexpected_row_state", "unclassified":
		return true
	}
	state, found := strings.CutPrefix(value, "sqlstate_")
	if !found || len(state) != 5 {
		return false
	}
	for _, character := range state {
		if !(character >= 'a' && character <= 'z' || character >= '0' && character <= '9') {
			return false
		}
	}
	return true
}

func validCorrelation(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for _, character := range value {
		if !(character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' || character >= '0' && character <= '9' || character == '-' || character == '_') {
			return false
		}
	}
	return true
}
