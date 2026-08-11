package observability

import (
	"context"
	"io"
	"log/slog"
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
	if operation != "http_request" && operation != "queue_sampler" && operation != "lifecycle" {
		operation = "unknown"
	}
	if !validOutcome(outcome) && !validStatusClass(outcome) {
		outcome = "unknown"
	}
	if safeStage != "validation" && safeStage != "dialogue" && safeStage != "judge" && safeStage != "queue" && safeStage != "finalization" {
		safeStage = ""
	}
	if safeCode != "" && safeCode != "database_unavailable" && safeCode != "operational_error" {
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
