package queue

import (
	"errors"
	"testing"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/google/uuid"
)

func TestRequestsRejectInvalidLeaseInputs(t *testing.T) {
	if err := (ClaimRequest{Kind: "other", WorkerID: "worker", LeaseDuration: time.Minute}).Validate(); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid kind error = %v", err)
	}
	lease := Lease{TaskID: uuid.New(), WorkerID: "worker", Token: 1}
	if err := (HeartbeatRequest{Lease: lease, LeaseDuration: 0}).Validate(); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid heartbeat error = %v", err)
	}
}

func TestTerminalOutcomesValidateSafeFailure(t *testing.T) {
	failure, err := domain.NewSafeFailure(domain.FailureStageDialogue, "invalid_response")
	if err != nil {
		t.Fatalf("NewSafeFailure: %v", err)
	}
	if _, err := Failed([32]byte{1}, failure); err != nil {
		t.Fatalf("valid failed outcome: %v", err)
	}
	if err := (TerminalOutcome{Status: domain.TaskFailed, Digest: [32]byte{1}}).Validate(); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("missing safe failure error = %v", err)
	}
}

func TestTerminalConflictErrorIsTypedAndSentinelCompatible(t *testing.T) {
	err := error(&TerminalConflictError{})
	if !errors.Is(err, ErrTerminalConflict) {
		t.Fatalf("errors.Is conflict = false")
	}
	var conflict *TerminalConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("errors.As conflict = false")
	}
}
