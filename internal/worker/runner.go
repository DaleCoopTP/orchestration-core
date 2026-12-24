package worker

import (
	"context"
	"errors"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
)

var ErrOperational = errors.New("worker operational failure")

type Clock interface {
	Now() time.Time
}

type Ticker interface {
	C() <-chan time.Time
	Stop()
}

type TickerFactory interface {
	NewTicker(time.Duration) Ticker
}

type Timer interface {
	C() <-chan time.Time
	Stop()
}

type TimerFactory interface {
	NewTimer(time.Duration) Timer
}

type ClaimHeartbeatStore interface {
	Claim(context.Context, queue.ClaimRequest) (queue.Lease, bool, error)
	Heartbeat(context.Context, queue.HeartbeatRequest) (time.Time, error)
}

type FailureResolver interface {
	ResolveFailure(context.Context, recovery.FailureRequest) (recovery.Resolution, error)
}

type Handler interface {
	Handle(context.Context, queue.Lease) error
}

type HandlerFunc func(context.Context, queue.Lease) error

func (f HandlerFunc) Handle(ctx context.Context, lease queue.Lease) error { return f(ctx, lease) }

type Observer interface {
	SetActiveHandlers(string, int)
	ObserveClaim(string, string)
	ObserveHandler(string, string)
	ObserveHeartbeat(string, string)
	ObserveQueueWait(string, time.Duration)
	ObserveHandlerDuration(string, time.Duration)
}

// FailureReporter records infrastructure failures that the runner survives.
type FailureReporter interface {
	ReportFailure(ctx context.Context, operation string, err error)
}

const (
	// storageTimeout bounds a claim or a failure transition so a stalled
	// connection cannot hold the poll loop or a pool slot.
	storageTimeout = 5 * time.Second
	// maxClaimBackoff caps the pause between claims while storage is failing.
	maxClaimBackoff = 5 * time.Second
)

type Runner struct {
	kind         queue.Kind
	workerID     string
	policy       recovery.Policy
	jitter       recovery.JitterSource
	clock        Clock
	tickers      TickerFactory
	timers       TimerFactory
	store        ClaimHeartbeatStore
	resolver     FailureResolver
	handler      Handler
	pollPeriod   time.Duration
	drainTimeout time.Duration
	observer     Observer
	reporter     FailureReporter
	afterFinal   func(context.Context, queue.Lease) error
}

func (r *Runner) SetObserver(observer Observer) { r.observer = observer }

func (r *Runner) SetFailureReporter(reporter FailureReporter) { r.reporter = reporter }

// SetAfterFinal registers a hook that runs once a task has become terminal and
// no follow-up task was queued for its item. It runs inside the task's slot; a
// failure is reported and must be recoverable elsewhere.
func (r *Runner) SetAfterFinal(hook func(context.Context, queue.Lease) error) { r.afterFinal = hook }

func NewRunner(
	kind queue.Kind,
	workerID string,
	policy recovery.Policy,
	jitter recovery.JitterSource,
	clock Clock,
	tickers TickerFactory,
	timers TimerFactory,
	store ClaimHeartbeatStore,
	resolver FailureResolver,
	handler Handler,
	pollPeriod time.Duration,
	drainTimeout time.Duration,
) (*Runner, error) {
	identityProbe := queue.ClaimRequest{Kind: kind, WorkerID: workerID, LeaseDuration: policy.TaskLease}
	if identityProbe.Validate() != nil || policy.Validate() != nil || jitter == nil || clock == nil ||
		tickers == nil || timers == nil || store == nil || resolver == nil || handler == nil || pollPeriod <= 0 || drainTimeout <= 0 {
		return nil, recovery.ErrInvalidPolicy
	}
	return &Runner{
		kind: kind, workerID: workerID, policy: policy, jitter: jitter, clock: clock,
		tickers: tickers, timers: timers, store: store, resolver: resolver, handler: handler,
		pollPeriod: pollPeriod, drainTimeout: drainTimeout,
	}, nil
}

// Run claims and processes tasks until ctx is cancelled, then drains active
// handlers. Storage failures never stop the runner: claims back off and retry,
// and a task whose outcome could not be stored is recovered through its lease.
// Only an internal configuration fault returns an error.
func (r *Runner) Run(ctx context.Context) error {
	poll := r.tickers.NewTicker(r.pollPeriod)
	defer poll.Stop()
	completed := make(chan error, r.policy.PoolSize)
	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHandlers()
	active := 0
	r.observeActive(active)
	stopping := false
	var operationalErr error
	var drain Timer
	var drainC <-chan time.Time
	var claimBackoff time.Duration
	var claimAllowedAt time.Time
	ctxDone := ctx.Done()
	beginStopping := func() {
		if stopping {
			return
		}
		stopping = true
		ctxDone = nil
		poll.Stop()
		if active > 0 {
			drain = r.timers.NewTimer(r.drainTimeout)
			drainC = drain.C()
		}
	}
	defer func() {
		if drain != nil {
			drain.Stop()
		}
	}()
	fill := func() {
		for active < r.policy.PoolSize && ctx.Err() == nil {
			claimedAt := r.clock.Now()
			if claimedAt.Before(claimAllowedAt) {
				return
			}
			lease, found, err := r.claim(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				claimBackoff = min(max(2*claimBackoff, r.pollPeriod), maxClaimBackoff)
				claimAllowedAt = r.clock.Now().Add(claimBackoff)
				r.observeClaim("failed")
				r.report(ctx, "task_claim", err)
				return
			}
			claimBackoff = 0
			if !found {
				r.observeClaim("not_claimed")
				return
			}
			r.observeClaim("claimed")
			if r.observer != nil {
				r.observer.ObserveQueueWait(string(r.kind), lease.Waited)
			}
			active++
			r.observeActive(active)
			go func() { completed <- r.runLease(handlerCtx, lease, claimedAt) }()
		}
	}

	for {
		if stopping && active == 0 {
			return operationalErr
		}
		select {
		case <-ctxDone:
			beginStopping()
		case <-drainC:
			drainC = nil
			cancelHandlers()
		case err := <-completed:
			active--
			r.observeActive(active)
			if err != nil && operationalErr == nil {
				operationalErr = ErrOperational
				beginStopping()
			}
			// Refill the freed slot at once; polling only discovers new work.
			if !stopping {
				fill()
			}
		case <-poll.C():
			if stopping || ctx.Err() != nil {
				beginStopping()
				continue
			}
			fill()
		}
	}
}

func (r *Runner) claim(ctx context.Context) (queue.Lease, bool, error) {
	claimCtx, cancel := context.WithTimeout(ctx, storageTimeout)
	defer cancel()
	return r.store.Claim(claimCtx, queue.ClaimRequest{
		Kind: r.kind, WorkerID: r.workerID, LeaseDuration: r.policy.TaskLease,
	})
}

// runLease supervises one handler. claimedAt is the local time just before the
// claim, so the renewal deadline is measured on a single clock and errs early.
func (r *Runner) runLease(ctx context.Context, lease queue.Lease, claimedAt time.Time) error {
	heartbeatDelay, err := r.policy.HeartbeatDelay(r.jitter)
	if err != nil {
		return ErrOperational
	}
	heartbeat := r.tickers.NewTicker(heartbeatDelay)
	defer heartbeat.Stop()
	handlerCtx, cancelHandler := context.WithCancel(ctx)
	defer cancelHandler()
	handlerDone := make(chan error, 1)
	go func() {
		startedAt := r.clock.Now()
		handlerErr := r.handler.Handle(handlerCtx, lease)
		if r.observer != nil {
			r.observer.ObserveHandlerDuration(string(r.kind), r.clock.Now().Sub(startedAt))
		}
		handlerDone <- handlerErr
	}()
	renewedAt := claimedAt

	for {
		select {
		case handlerErr := <-handlerDone:
			return r.settle(ctx, lease, handlerErr)
		case <-heartbeat.C():
			attemptedAt := r.clock.Now()
			heartbeatCtx, cancel := context.WithTimeout(ctx, r.policy.HeartbeatTimeout)
			_, err := r.store.Heartbeat(heartbeatCtx, queue.HeartbeatRequest{
				Lease: lease, LeaseDuration: r.policy.TaskLease,
			})
			cancel()
			if err == nil {
				renewedAt = attemptedAt
				r.observeHeartbeat("success")
				continue
			}
			if !errors.Is(err, queue.ErrLeaseLost) {
				r.observeHeartbeat("failed")
				r.report(ctx, "task_heartbeat", err)
				// The lease is still ours, so keep working while at least one
				// more heartbeat fits before the lease could expire.
				if r.clock.Now().Add(heartbeatDelay).Before(renewedAt.Add(r.policy.TaskLease - r.policy.SafetyMargin)) {
					continue
				}
			} else {
				r.observeHeartbeat("lease_lost")
			}
			cancelHandler()
			<-handlerDone
			return nil
		}
	}
}

// settle records the handler outcome. Untyped errors are infrastructure
// failures: the attempt is released for retry, and if that write fails too the
// reaper recovers the task once the lease expires.
func (r *Runner) settle(ctx context.Context, lease queue.Lease, handlerErr error) error {
	if handlerErr == nil {
		r.observeHandler("success")
		if lease.Kind == queue.Judge {
			r.itemFinished(ctx, lease)
		}
		return nil
	}
	if ctx.Err() == nil && errors.Is(handlerErr, queue.ErrLeaseLost) {
		r.observeHandler("lease_lost")
		return nil
	}
	r.observeHandler("failed")
	if ctx.Err() != nil {
		return nil
	}
	failure, typed := recovery.AsHandlerFailure(handlerErr)
	if !typed {
		r.report(ctx, "task_handler", handlerErr)
		safe, err := domain.NewSafeFailure(domain.FailureStageQueue, "infrastructure_unavailable")
		if err != nil {
			return ErrOperational
		}
		if failure, err = recovery.NewHandlerFailure(recovery.Retryable, safe); err != nil {
			return ErrOperational
		}
	}
	request := recovery.FailureRequest{Lease: lease, Failure: failure}
	if failure.Retryability() == recovery.Retryable {
		delay, err := r.policy.RetryDelay(lease.Kind, lease.Attempt, r.jitter)
		if err != nil {
			return ErrOperational
		}
		request.RetryAfter = max(delay, min(failure.RetryAfter(), r.policy.RetryCap))
	}
	resolveCtx, cancel := context.WithTimeout(ctx, storageTimeout)
	defer cancel()
	resolution, err := r.resolver.ResolveFailure(resolveCtx, request)
	if err != nil {
		if !errors.Is(err, queue.ErrLeaseLost) {
			r.report(ctx, "task_release", err)
		}
		return nil
	}
	if resolution == recovery.ResolutionFailed || resolution == recovery.ResolutionDeadLetter {
		r.itemFinished(ctx, lease)
	}
	return nil
}

func (r *Runner) itemFinished(ctx context.Context, lease queue.Lease) {
	if r.afterFinal == nil || ctx.Err() != nil {
		return
	}
	if err := r.afterFinal(ctx, lease); err != nil && ctx.Err() == nil {
		r.report(ctx, "finalization", err)
	}
}

func (r *Runner) report(ctx context.Context, operation string, err error) {
	if r.reporter != nil {
		r.reporter.ReportFailure(ctx, operation, err)
	}
}

func (r *Runner) observeActive(count int) {
	if r.observer != nil {
		r.observer.SetActiveHandlers(string(r.kind), count)
	}
}

func (r *Runner) observeClaim(outcome string) {
	if r.observer != nil {
		r.observer.ObserveClaim(string(r.kind), outcome)
	}
}

func (r *Runner) observeHandler(outcome string) {
	if r.observer != nil {
		r.observer.ObserveHandler(string(r.kind), outcome)
	}
}

func (r *Runner) observeHeartbeat(outcome string) {
	if r.observer != nil {
		r.observer.ObserveHeartbeat(string(r.kind), outcome)
	}
}

type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now() }

type systemTicker struct{ ticker *time.Ticker }

func (t systemTicker) C() <-chan time.Time { return t.ticker.C }
func (t systemTicker) Stop()               { t.ticker.Stop() }

type SystemTickerFactory struct{}

func (SystemTickerFactory) NewTicker(interval time.Duration) Ticker {
	return systemTicker{ticker: time.NewTicker(interval)}
}

type systemTimer struct{ timer *time.Timer }

func (t systemTimer) C() <-chan time.Time { return t.timer.C }
func (t systemTimer) Stop()               { t.timer.Stop() }

type SystemTimerFactory struct{}

func (SystemTimerFactory) NewTimer(interval time.Duration) Timer {
	return systemTimer{timer: time.NewTimer(interval)}
}
