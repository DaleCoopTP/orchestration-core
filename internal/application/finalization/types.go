package finalization

import (
	"context"
	"errors"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/google/uuid"
)

var (
	ErrInvalidPolicy       = errors.New("invalid finalization policy")
	ErrInvalidSnapshot     = errors.New("invalid finalization snapshot")
	ErrIntegrityConflict   = errors.New("finalization integrity conflict")
	ErrLeaseLost           = errors.New("finalization lease lost")
	ErrStorage             = errors.New("finalization storage failure")
	ErrCommitIndeterminate = errors.New("finalization commit indeterminate")
)

const (
	SummarySchemaV1 = "orchestration-result/v1"
	SeedEncodingV1  = "base64url-no-padding"
	MaxSummaryBytes = 256 * 1024
	IntegrityCode   = domain.FailureCode("integrity_failure")
	ExhaustedCode   = domain.FailureCode("attempts_exhausted")
)

type Lease struct {
	RunID         uuid.UUID
	WorkerID      string
	Token         uint64
	Attempt       int
	RecoveryToken uint64
	ExpiresAt     time.Time
}

func (l Lease) Validate() error {
	if l.RunID == uuid.Nil || l.WorkerID == "" || l.Token == 0 || l.Attempt <= 0 ||
		l.Token != uint64(l.Attempt) || l.ExpiresAt.IsZero() {
		return ErrLeaseLost
	}
	return nil
}

type SafeFailure struct {
	Stage domain.FailureStage
	Code  domain.FailureCode
}

func (f SafeFailure) Validate() error {
	_, err := domain.NewSafeFailure(f.Stage, f.Code)
	return err
}

type Task struct {
	ID             uuid.UUID
	Kind           queue.Kind
	RunID          uuid.UUID
	RunItemID      uuid.UUID
	DialogueID     *uuid.UUID
	Status         domain.TaskStatus
	Attempt        int
	TerminalDigest [32]byte
	Failure        *SafeFailure
}

type Dialogue struct {
	ID                uuid.UUID
	RunID             uuid.UUID
	RunItemID         uuid.UUID
	TaskID            uuid.UUID
	SuccessfulAttempt int
	TranscriptDigest  [32]byte
}

type Evaluation struct {
	ID               uuid.UUID
	RunID            uuid.UUID
	RunItemID        uuid.UUID
	TaskID           uuid.UUID
	DialogueID       uuid.UUID
	ResponseDigest   [32]byte
	Verdict          domain.Verdict
	ScoreBasisPoints int
}

type Item struct {
	ID           uuid.UUID
	RunID        uuid.UUID
	Ordinal      uint64
	SampleIndex  uint64
	Seed         [32]byte
	Status       domain.ItemStatus
	Failure      *SafeFailure
	DialogueTask *Task
	JudgeTask    *Task
	Dialogue     *Dialogue
	Evaluation   *Evaluation
}

type Snapshot struct {
	RunID          uuid.UUID
	Status         domain.RunStatus
	ProfileKey     string
	ProfileVersion string
	SeedRoot       [32]byte
	ManifestDigest [32]byte
	Items          []Item
}

type Result struct {
	RunID          uuid.UUID
	TerminalStatus domain.RunStatus
	SummaryVersion string
	Summary        []byte
	Digest         [32]byte
	Failure        *SafeFailure
}

type Store interface {
	Acquire(context.Context, string, Policy) (Lease, bool, error)
	AcquireRun(context.Context, uuid.UUID, string, Policy) (Lease, bool, error)
	LoadSnapshot(context.Context, Lease) (Snapshot, error)
	CommitResult(context.Context, Lease, Result) error
	ScheduleRetry(context.Context, Lease, time.Duration) error
}
