package worker

import (
	"context"
	"errors"
	"time"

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
}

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
	identityProbe := queue.ClaimRequest{Kind: kind, WorkerID: workerID, Now: time.Unix(1, 0), LeaseDuration: policy.TaskLease}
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

func (r *Runner) Run(ctx context.Context) error {
	poll := r.tickers.NewTicker(r.pollPeriod)
	defer poll.Stop()
	completed := make(chan error, r.policy.PoolSize)
	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHandlers()
	active := 0
	stopping := false
	var operationalErr error
	var drain Timer
	var drainC <-chan time.Time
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
			if err != nil && operationalErr == nil {
				operationalErr = ErrOperational
				beginStopping()
			}
		case <-poll.C():
			if stopping || ctx.Err() != nil {
				beginStopping()
				continue
			}
			for active < r.policy.PoolSize && ctx.Err() == nil {
				now := r.clock.Now()
				lease, found, err := r.store.Claim(ctx, queue.ClaimRequest{
					Kind: r.kind, WorkerID: r.workerID, Now: now, LeaseDuration: r.policy.TaskLease,
				})
				if err != nil {
					operationalErr = ErrOperational
					beginStopping()
					break
				}
				if !found {
					break
				}
				active++
				go func() { completed <- r.runLease(handlerCtx, lease) }()
			}
		}
	}
}

func (r *Runner) runLease(ctx context.Context, lease queue.Lease) error {
	heartbeatDelay, err := r.policy.HeartbeatDelay(r.jitter)
	if err != nil {
		return ErrOperational
	}
	heartbeat := r.tickers.NewTicker(heartbeatDelay)
	defer heartbeat.Stop()
	handlerCtx, cancelHandler := context.WithCancel(ctx)
	defer cancelHandler()
	handlerDone := make(chan error, 1)
	go func() { handlerDone <- r.handler.Handle(handlerCtx, lease) }()

	for {
		select {
		case handlerErr := <-handlerDone:
			if handlerErr == nil {
				return nil
			}
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(handlerErr, queue.ErrLeaseLost) {
				return nil
			}
			failure, ok := recovery.AsHandlerFailure(handlerErr)
			if !ok {
				return ErrOperational
			}
			now := r.clock.Now()
			request := recovery.FailureRequest{Lease: lease, Now: now, Failure: failure}
			if failure.Retryability() == recovery.Retryable {
				delay, err := r.policy.RetryDelay(lease.Kind, lease.Attempt, r.jitter)
				if err != nil {
					return ErrOperational
				}
				request.NextAttemptAt = now.Add(delay)
			}
			if _, err := r.resolver.ResolveFailure(ctx, request); err != nil && !errors.Is(err, queue.ErrLeaseLost) {
				return ErrOperational
			}
			return nil
		case <-heartbeat.C():
			now := r.clock.Now()
			heartbeatCtx, cancel := context.WithTimeout(ctx, r.policy.HeartbeatTimeout)
			_, err := r.store.Heartbeat(heartbeatCtx, queue.HeartbeatRequest{
				Lease: lease, Now: now, LeaseDuration: r.policy.TaskLease,
			})
			cancel()
			if err == nil {
				continue
			}
			cancelHandler()
			<-handlerDone
			if errors.Is(err, queue.ErrLeaseLost) {
				return nil
			}
			return ErrOperational
		}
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
