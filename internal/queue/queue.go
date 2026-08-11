package queue

import (
	"errors"
	"math"
	"strings"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/google/uuid"
)

var (
	ErrInvalidRequest       = errors.New("invalid queue request")
	ErrLeaseLost            = errors.New("task lease lost")
	ErrInvalidLeaseInterval = errors.New("invalid lease interval")
	ErrTerminalConflict     = errors.New("terminal outcome conflict")
	ErrStorage              = errors.New("queue storage failure")
)

type Kind string

type TerminalConflictError struct{}

func (*TerminalConflictError) Error() string { return ErrTerminalConflict.Error() }

func (*TerminalConflictError) Unwrap() error { return ErrTerminalConflict }

const (
	Dialogue Kind = "dialogue"
	Judge    Kind = "judge"

	DefaultMaxAttempts = 3
)

func (k Kind) Valid() bool { return k == Dialogue || k == Judge }

type ClaimRequest struct {
	Kind          Kind
	WorkerID      string
	Now           time.Time
	LeaseDuration time.Duration
}

func (r ClaimRequest) Validate() error {
	if !r.Kind.Valid() || !validWorker(r.WorkerID) || r.Now.IsZero() || !validExpiry(r.Now, r.LeaseDuration) {
		return ErrInvalidRequest
	}
	return nil
}

type Lease struct {
	TaskID     uuid.UUID
	RunID      uuid.UUID
	RunItemID  uuid.UUID
	DialogueID *uuid.UUID
	Kind       Kind
	WorkerID   string
	Token      uint64
	Attempt    int
	StartedAt  time.Time
	ExpiresAt  time.Time
}

func (l Lease) ValidateIdentity() error {
	if l.TaskID == uuid.Nil || !validWorker(l.WorkerID) || l.Token == 0 || l.Token > math.MaxInt64 {
		return ErrInvalidRequest
	}
	return nil
}

type HeartbeatRequest struct {
	Lease         Lease
	Now           time.Time
	LeaseDuration time.Duration
}

func (r HeartbeatRequest) Validate() error {
	if r.Lease.ValidateIdentity() != nil || r.Now.IsZero() || !validExpiry(r.Now, r.LeaseDuration) {
		return ErrInvalidRequest
	}
	return nil
}

type TerminalOutcome struct {
	Status  domain.TaskStatus
	Digest  [32]byte
	Failure *domain.SafeFailure
}

func Done(digest [32]byte) TerminalOutcome {
	return TerminalOutcome{Status: domain.TaskDone, Digest: digest}
}

func Failed(digest [32]byte, failure domain.SafeFailure) (TerminalOutcome, error) {
	if failure.Validate() != nil {
		return TerminalOutcome{}, ErrInvalidRequest
	}
	return TerminalOutcome{Status: domain.TaskFailed, Digest: digest, Failure: &failure}, nil
}

func (o TerminalOutcome) Validate() error {
	switch o.Status {
	case domain.TaskDone:
		if o.Failure != nil {
			return ErrInvalidRequest
		}
	case domain.TaskFailed:
		if o.Failure == nil || o.Failure.Validate() != nil {
			return ErrInvalidRequest
		}
	default:
		return ErrInvalidRequest
	}
	return nil
}

type TerminalRequest struct {
	Lease   Lease
	Now     time.Time
	Outcome TerminalOutcome
}

func (r TerminalRequest) Validate() error {
	if r.Lease.ValidateIdentity() != nil || r.Now.IsZero() || r.Outcome.Validate() != nil {
		return ErrInvalidRequest
	}
	return nil
}

type TerminalResult string

const (
	TerminalApplied        TerminalResult = "applied"
	TerminalAlreadyApplied TerminalResult = "already_applied"
)

func validWorker(worker string) bool {
	return worker == strings.TrimSpace(worker) && len(worker) > 0 && len(worker) <= 256
}

func validExpiry(now time.Time, duration time.Duration) bool {
	return duration > 0 && now.Add(duration).After(now)
}
