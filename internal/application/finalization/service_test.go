package finalization

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
)

func TestIndeterminateCommitDoesNotScheduleAnotherMutation(t *testing.T) {
	store := &serviceStore{snapshot: validSnapshot(domain.VerdictPass), commitErr: ErrCommitIndeterminate}
	service, _ := NewService(store, DefaultPolicy())
	lease := validFinalizationLease(store.snapshot.RunID, 1)
	if err := service.Process(context.Background(), lease); !errors.Is(err, ErrCommitIndeterminate) {
		t.Fatalf("Process() = %v", err)
	}
	if store.commits != 1 || store.retries != 0 {
		t.Fatalf("mutations = commits:%d retries:%d", store.commits, store.retries)
	}
}

func TestRecoveryLeaseTerminalizesAttemptsExhausted(t *testing.T) {
	store := &serviceStore{snapshot: validSnapshot(domain.VerdictPass)}
	service, _ := NewService(store, DefaultPolicy())
	lease := validFinalizationLease(store.snapshot.RunID, 3)
	lease.RecoveryToken = 1
	if err := service.Process(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	if store.result.TerminalStatus != domain.RunFailed || store.result.Failure == nil || store.result.Failure.Code != ExhaustedCode {
		t.Fatalf("result = %+v", store.result)
	}
}

type serviceStore struct {
	snapshot         Snapshot
	commitErr        error
	commits, retries int
	result           Result
}

func (*serviceStore) Acquire(context.Context, string, Policy) (Lease, bool, error) {
	return Lease{}, false, nil
}
func (s *serviceStore) LoadSnapshot(context.Context, Lease) (Snapshot, error) { return s.snapshot, nil }
func (s *serviceStore) CommitResult(_ context.Context, _ Lease, result Result) error {
	s.commits++
	s.result = result
	return s.commitErr
}
func (s *serviceStore) ScheduleRetry(context.Context, Lease, time.Duration) error {
	s.retries++
	return nil
}
func validFinalizationLease(runID [16]byte, attempt int) Lease {
	return Lease{RunID: runID, WorkerID: "worker", Token: uint64(attempt), Attempt: attempt, ExpiresAt: time.Now().Add(time.Minute)}
}
