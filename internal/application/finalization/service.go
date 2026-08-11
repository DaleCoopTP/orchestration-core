package finalization

import (
	"context"
	"errors"
)

type Service struct {
	store  Store
	policy Policy
}

func NewService(store Store, policy Policy) (*Service, error) {
	if store == nil || policy.Validate() != nil {
		return nil, ErrInvalidPolicy
	}
	return &Service{store: store, policy: policy}, nil
}

func (s *Service) Process(ctx context.Context, lease Lease) error {
	if lease.Validate() != nil {
		return ErrLeaseLost
	}
	snapshot, err := s.store.LoadSnapshot(ctx, lease)
	if err != nil {
		if errors.Is(err, ErrLeaseLost) {
			return ErrLeaseLost
		}
		return s.retry(ctx, lease, Snapshot{})
	}
	var forcedFailure *SafeFailure
	if lease.RecoveryToken > 0 {
		forcedFailure = &SafeFailure{Stage: "finalization", Code: ExhaustedCode}
	}
	result, err := BuildResult(snapshot, forcedFailure)
	if err != nil {
		failure := SafeFailure{Stage: "finalization", Code: IntegrityCode}
		result, err = BuildResult(snapshot, &failure)
		if err != nil {
			return s.retry(ctx, lease, snapshot)
		}
	}
	if err := s.store.CommitResult(ctx, lease, result); err != nil {
		if errors.Is(err, ErrCommitIndeterminate) {
			return err
		}
		if errors.Is(err, ErrLeaseLost) || errors.Is(err, ErrIntegrityConflict) {
			return err
		}
		return s.retry(ctx, lease, snapshot)
	}
	return nil
}

func (s *Service) retry(ctx context.Context, lease Lease, snapshot Snapshot) error {
	if lease.Attempt >= s.policy.MaxAttempts {
		if snapshot.RunID == lease.RunID {
			failure := SafeFailure{Stage: "finalization", Code: ExhaustedCode}
			result, err := BuildResult(snapshot, &failure)
			if err == nil {
				return s.store.CommitResult(ctx, lease, result)
			}
		}
		return ErrStorage
	}
	delay, err := s.policy.RetryDelay(lease.Attempt)
	if err != nil {
		return err
	}
	return s.store.ScheduleRetry(ctx, lease, delay)
}
