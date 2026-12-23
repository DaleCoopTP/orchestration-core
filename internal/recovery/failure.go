package recovery

import (
	"crypto/sha256"
	"errors"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
)

const failureDigestDomain = "orchestration-core/task-failure/v1"

var ErrInvalidRequest = errors.New("invalid recovery request")

type Retryability string

const (
	Retryable Retryability = "retryable"
	Permanent Retryability = "permanent"
)

type HandlerFailure struct {
	retryability Retryability
	failure      domain.SafeFailure
	retryAfter   time.Duration
}

func NewHandlerFailure(retryability Retryability, failure domain.SafeFailure) (*HandlerFailure, error) {
	if retryability != Retryable && retryability != Permanent || failure.Validate() != nil {
		return nil, ErrInvalidRequest
	}
	return &HandlerFailure{retryability: retryability, failure: failure}, nil
}

func (f *HandlerFailure) Error() string {
	if f == nil {
		return "task handler failure"
	}
	return string(f.retryability) + " task handler failure"
}

func (f *HandlerFailure) Retryability() Retryability {
	if f == nil {
		return ""
	}
	return f.retryability
}

func (f *HandlerFailure) SafeFailure() domain.SafeFailure {
	if f == nil {
		return domain.SafeFailure{}
	}
	return f.failure
}

// WithRetryAfter sets the earliest useful retry, as reported by the dependency.
func (f *HandlerFailure) WithRetryAfter(delay time.Duration) *HandlerFailure {
	delayed := *f
	delayed.retryAfter = max(delay, 0)
	return &delayed
}

func (f *HandlerFailure) RetryAfter() time.Duration {
	if f == nil {
		return 0
	}
	return f.retryAfter
}

func AsHandlerFailure(err error) (*HandlerFailure, bool) {
	var failure *HandlerFailure
	ok := errors.As(err, &failure)
	return failure, ok
}

func FailureDigest(status domain.TaskStatus, failure domain.SafeFailure) ([32]byte, error) {
	if status != domain.TaskFailed && status != domain.TaskDeadLetter || failure.Validate() != nil {
		return [32]byte{}, ErrInvalidRequest
	}
	payload := failureDigestDomain + "\x00" + string(status) + "\x00" + string(failure.Stage()) + "\x00" + string(failure.Code())
	return sha256.Sum256([]byte(payload)), nil
}
