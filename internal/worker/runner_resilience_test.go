package worker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
)

func TestRunnerSurvivesClaimFailureAndBacksOff(t *testing.T) {
	clock := &movingClock{now: time.Unix(1_000, 0)}
	store := &fakeStore{leases: []queue.Lease{testLease(1)}, claimErrs: []error{queue.ErrStorage}}
	reporter := newFakeReporter()
	tickers := newFakeTickerFactory()
	handled := make(chan struct{})
	runner := newRunnerWith(t, recovery.DefaultPolicy(), clock, tickers, store, fakeResolver{}, reporter,
		HandlerFunc(func(context.Context, queue.Lease) error { close(handled); return nil }))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	poll := <-tickers.created

	poll.tick <- time.Now()
	if operation := <-reporter.operations; operation != "task_claim" {
		t.Fatalf("reported operation = %s", operation)
	}
	poll.tick <- time.Now()
	poll.tick <- time.Now()
	for len(poll.tick) > 0 {
		time.Sleep(time.Millisecond)
	}
	if got := store.claimCount(); got != 1 {
		t.Fatalf("claims during backoff = %d, want 1", got)
	}
	clock.advance(maxClaimBackoff)
	poll.tick <- time.Now()
	<-handled
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("runner stopped with %v", err)
	}
}

func TestRunLeaseToleratesTransientHeartbeatFailure(t *testing.T) {
	clock := &movingClock{now: time.Unix(1_000, 0)}
	store := &fakeStore{heartbeatErr: queue.ErrStorage}
	reporter := newFakeReporter()
	tickers := newFakeTickerFactory()
	started := make(chan struct{})
	canceled := make(chan struct{})
	policy := recovery.DefaultPolicy()
	runner := newRunnerWith(t, policy, clock, tickers, store, fakeResolver{}, reporter,
		HandlerFunc(func(ctx context.Context, _ queue.Lease) error {
			close(started)
			<-ctx.Done()
			close(canceled)
			return ctx.Err()
		}))
	done := make(chan error, 1)
	go func() { done <- runner.runLease(context.Background(), testLease(1), clock.Now()) }()
	heartbeat := <-tickers.created
	<-started

	for elapsed := policy.HeartbeatInterval; elapsed <= 2*policy.HeartbeatInterval; elapsed += policy.HeartbeatInterval {
		clock.advance(policy.HeartbeatInterval)
		heartbeat.tick <- time.Now()
		<-reporter.operations
		select {
		case <-canceled:
			t.Fatalf("handler cancelled after %v while the lease was still valid", elapsed)
		case <-time.After(10 * time.Millisecond):
		}
	}
	clock.advance(policy.HeartbeatInterval)
	heartbeat.tick <- time.Now()
	<-canceled
	if err := <-done; err != nil {
		t.Fatalf("runLease() = %v", err)
	}
	if clock.Now().Sub(time.Unix(1_000, 0)) >= policy.TaskLease {
		t.Fatal("handler outlived the lease")
	}
}

func TestInfrastructureFailureReleasesTaskForRetry(t *testing.T) {
	for _, resolveErr := range []error{nil, recovery.ErrStorage} {
		reporter := newFakeReporter()
		resolver := &recordingResolver{err: resolveErr}
		runner := newRunnerWith(t, recovery.DefaultPolicy(), &movingClock{now: time.Unix(1_000, 0)}, newFakeTickerFactory(), &fakeStore{}, resolver, reporter,
			HandlerFunc(func(context.Context, queue.Lease) error { return errors.New("connection reset") }))
		if err := runner.runLease(context.Background(), testLease(1), time.Unix(1_000, 0)); err != nil {
			t.Fatalf("runLease() = %v", err)
		}
		if len(resolver.requests) != 1 {
			t.Fatalf("resolutions = %d", len(resolver.requests))
		}
		request := resolver.requests[0]
		if request.Failure.Retryability() != recovery.Retryable || request.Failure.SafeFailure().Stage() != domain.FailureStageQueue || request.RetryAfter <= 0 {
			t.Fatalf("resolution = %+v", request)
		}
	}
}

func newRunnerWith(t *testing.T, policy recovery.Policy, clock Clock, tickers *fakeTickerFactory, store *fakeStore, resolver FailureResolver, reporter FailureReporter, handler Handler) *Runner {
	t.Helper()
	runner, err := NewRunner(
		queue.Dialogue, "test-worker", policy, recovery.NoJitter{}, clock,
		tickers, tickers, store, resolver, handler, time.Second, 10*time.Second,
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	runner.SetFailureReporter(reporter)
	return runner
}

type movingClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *movingClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *movingClock) advance(duration time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(duration)
}

type fakeReporter struct{ operations chan string }

func newFakeReporter() fakeReporter { return fakeReporter{operations: make(chan string, 16)} }

func (r fakeReporter) ReportFailure(_ context.Context, operation string, _ error) {
	r.operations <- operation
}

type recordingResolver struct {
	requests   []recovery.FailureRequest
	err        error
	resolution recovery.Resolution
}

func (r *recordingResolver) ResolveFailure(_ context.Context, request recovery.FailureRequest) (recovery.Resolution, error) {
	r.requests = append(r.requests, request)
	if r.resolution != "" {
		return r.resolution, r.err
	}
	return recovery.ResolutionRequeued, r.err
}

func TestRunnerRefillsFreedSlotWithoutWaitingForPoll(t *testing.T) {
	policy := recovery.DefaultPolicy()
	policy.PoolSize = 1
	store := &fakeStore{leases: []queue.Lease{testLease(1), testLease(2), testLease(3)}}
	tickers := newFakeTickerFactory()
	handled := make(chan struct{}, 3)
	runner := newRunnerWith(t, policy, &movingClock{now: time.Unix(1_000, 0)}, tickers, store, fakeResolver{}, newFakeReporter(),
		HandlerFunc(func(context.Context, queue.Lease) error { handled <- struct{}{}; return nil }))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	poll := <-tickers.created
	poll.tick <- time.Now()
	for index := range 3 {
		select {
		case <-handled:
		case <-time.After(5 * time.Second):
			t.Fatalf("task %d waited for another poll", index+1)
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("runner stopped with %v", err)
	}
}

func TestAfterFinalRunsOnlyWhenTheItemHasNoMoreWork(t *testing.T) {
	safe, _ := domain.NewSafeFailure(domain.FailureStageDialogue, "broken")
	permanent, _ := recovery.NewHandlerFailure(recovery.Permanent, safe)
	for name, test := range map[string]struct {
		kind       queue.Kind
		result     error
		resolution recovery.Resolution
		resolveErr error
		want       int
	}{
		"judge done":            {kind: queue.Judge, want: 1},
		"dialogue done":         {kind: queue.Dialogue, want: 0},
		"dialogue failed":       {kind: queue.Dialogue, result: permanent, resolution: recovery.ResolutionFailed, want: 1},
		"judge dead letter":     {kind: queue.Judge, result: permanent, resolution: recovery.ResolutionDeadLetter, want: 1},
		"requeued":              {kind: queue.Judge, result: permanent, resolution: recovery.ResolutionRequeued, want: 0},
		"resolution not stored": {kind: queue.Judge, result: permanent, resolution: recovery.ResolutionFailed, resolveErr: recovery.ErrStorage, want: 0},
		"lease lost":            {kind: queue.Judge, result: queue.ErrLeaseLost, want: 0},
	} {
		t.Run(name, func(t *testing.T) {
			reporter := newFakeReporter()
			resolver := &recordingResolver{resolution: test.resolution, err: test.resolveErr}
			runner := newRunnerWith(t, recovery.DefaultPolicy(), &movingClock{now: time.Unix(1_000, 0)}, newFakeTickerFactory(), &fakeStore{}, resolver, reporter,
				HandlerFunc(func(context.Context, queue.Lease) error { return test.result }))
			calls := 0
			runner.SetAfterFinal(func(context.Context, queue.Lease) error {
				calls++
				return errors.New("finalization failed")
			})
			lease := testLease(1)
			lease.Kind = test.kind
			if err := runner.runLease(context.Background(), lease, time.Unix(1_000, 0)); err != nil {
				t.Fatalf("a failed hook stopped the runner: %v", err)
			}
			if calls != test.want {
				t.Fatalf("hook calls = %d, want %d", calls, test.want)
			}
		})
	}
}

func TestRetryIsNotScheduledBeforeTheDependencyAllowsIt(t *testing.T) {
	policy := recovery.DefaultPolicy()
	safe, _ := domain.NewSafeFailure(domain.FailureStageDialogue, "inference_unavailable")
	failure, _ := recovery.NewHandlerFailure(recovery.Retryable, safe)
	for hint, want := range map[time.Duration]time.Duration{
		0:                    policy.DialogueRetryBase,
		time.Millisecond:     policy.DialogueRetryBase,
		90 * time.Second:     90 * time.Second,
		2 * policy.RetryCap:  policy.RetryCap,
		-1 * time.Nanosecond: policy.DialogueRetryBase,
	} {
		resolver := &recordingResolver{}
		runner := newRunnerWith(t, policy, &movingClock{now: time.Unix(1_000, 0)}, newFakeTickerFactory(), &fakeStore{}, resolver, newFakeReporter(),
			HandlerFunc(func(context.Context, queue.Lease) error { return failure.WithRetryAfter(hint) }))
		if err := runner.runLease(context.Background(), testLease(1), time.Unix(1_000, 0)); err != nil {
			t.Fatal(err)
		}
		if got := resolver.requests[0].RetryAfter; got != want {
			t.Fatalf("retry after a hint of %v = %v, want %v", hint, got, want)
		}
	}
}
