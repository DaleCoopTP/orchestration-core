package recovery

import (
	"errors"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/queue"
)

var ErrStorage = errors.New("recovery storage failure")

type FailureRequest struct {
	Lease         queue.Lease
	Now           time.Time
	Failure       *HandlerFailure
	NextAttemptAt time.Time
}

func (r FailureRequest) Validate() error {
	if r.Lease.ValidateIdentity() != nil || r.Now.IsZero() || r.Failure == nil {
		return ErrInvalidRequest
	}
	if r.Failure.retryability != Retryable && r.Failure.retryability != Permanent || r.Failure.failure.Validate() != nil {
		return ErrInvalidRequest
	}
	if r.Failure.retryability == Retryable && !r.NextAttemptAt.After(r.Now) {
		return ErrInvalidRequest
	}
	return nil
}

type Resolution string

const (
	ResolutionRequeued   Resolution = "requeued"
	ResolutionFailed     Resolution = "failed"
	ResolutionDeadLetter Resolution = "dead_letter"
)

type ReapSummary struct {
	Requeued   int
	DeadLetter int
}

func (s ReapSummary) Count() int { return s.Requeued + s.DeadLetter }
