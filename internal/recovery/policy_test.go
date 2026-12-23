package recovery

import (
	"errors"
	"testing"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
)

func TestDefaultPolicyAndBackoff(t *testing.T) {
	policy := DefaultPolicy()
	if err := policy.Validate(); err != nil {
		t.Fatalf("default policy: %v", err)
	}
	tests := []struct {
		kind    queue.Kind
		attempt int
		want    time.Duration
	}{
		{queue.Dialogue, 1, 5 * time.Second},
		{queue.Dialogue, 3, 20 * time.Second},
		{queue.Dialogue, 20, 5 * time.Minute},
		{queue.Judge, 1, 2 * time.Second},
		{queue.Judge, 3, 8 * time.Second},
		{queue.Judge, 20, 5 * time.Minute},
	}
	for _, test := range tests {
		got, err := policy.RetryDelay(test.kind, test.attempt, NoJitter{})
		if err != nil || got != test.want {
			t.Fatalf("delay %s/%d = %v/%v, want %v", test.kind, test.attempt, got, err, test.want)
		}
	}
}

func TestTypedRetryability(t *testing.T) {
	safe, err := domain.NewSafeFailure(domain.FailureStageDialogue, "temporary_unavailable")
	if err != nil {
		t.Fatalf("safe failure: %v", err)
	}
	failure, err := NewHandlerFailure(Retryable, safe)
	if err != nil {
		t.Fatalf("handler failure: %v", err)
	}
	wrapped := errors.Join(errors.New("handler stopped"), failure)
	got, ok := AsHandlerFailure(wrapped)
	if !ok || got.Retryability() != Retryable || got.SafeFailure().Code() != safe.Code() {
		t.Fatalf("typed failure = %#v/%t", got, ok)
	}
	if _, ok := AsHandlerFailure(errors.New("retry me")); ok {
		t.Fatal("untyped error was classified")
	}
}

func TestUniformJitterSpreadsDelaysWithinPolicy(t *testing.T) {
	policy := DefaultPolicy()
	delays := map[time.Duration]struct{}{}
	for range 1000 {
		heartbeat, err := policy.HeartbeatDelay(UniformJitter{})
		if err != nil {
			t.Fatalf("heartbeat delay: %v", err)
		}
		delays[heartbeat] = struct{}{}
		retry, err := policy.RetryDelay(queue.Dialogue, 1, UniformJitter{})
		if err != nil || retry < 4500*time.Millisecond || retry > 5500*time.Millisecond {
			t.Fatalf("retry delay = %v/%v", retry, err)
		}
	}
	if len(delays) < 100 {
		t.Fatalf("distinct heartbeat delays = %d", len(delays))
	}
}
