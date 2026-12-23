package recovery

import (
	"context"
	"time"
)

// reapTimeout bounds one reaper transaction so a stalled connection cannot stop
// recovery for good.
const reapTimeout = 10 * time.Second

type Reaper interface {
	ReapExpired(context.Context) (ReapSummary, error)
}

type FailureReporter interface {
	ReportFailure(ctx context.Context, operation string, err error)
}

type SupervisorTicker interface {
	C() <-chan time.Time
	Stop()
}

type SupervisorTickerFactory interface {
	NewTicker(time.Duration) SupervisorTicker
}

type Supervisor struct {
	policy   Policy
	tickers  SupervisorTickerFactory
	reaper   Reaper
	reporter FailureReporter
}

func (s *Supervisor) SetFailureReporter(reporter FailureReporter) { s.reporter = reporter }

func NewSupervisor(policy Policy, tickers SupervisorTickerFactory, reaper Reaper) (*Supervisor, error) {
	if policy.Validate() != nil || tickers == nil || reaper == nil {
		return nil, ErrInvalidPolicy
	}
	return &Supervisor{policy: policy, tickers: tickers, reaper: reaper}, nil
}

// Run reaps on every tick until ctx is cancelled. A failed pass is reported and
// retried on the next tick: leases stay expired in PostgreSQL, nothing is lost.
func (s *Supervisor) Run(ctx context.Context) error {
	ticker := s.tickers.NewTicker(s.policy.ReaperInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
			if ctx.Err() != nil {
				return nil
			}
			s.reap(ctx)
		}
	}
}

func (s *Supervisor) reap(ctx context.Context) {
	reapCtx, cancel := context.WithTimeout(ctx, reapTimeout)
	defer cancel()
	if _, err := s.reaper.ReapExpired(reapCtx); err != nil && ctx.Err() == nil && s.reporter != nil {
		s.reporter.ReportFailure(ctx, "lease_reaper", err)
	}
}

type systemSupervisorTicker struct{ ticker *time.Ticker }

func (t systemSupervisorTicker) C() <-chan time.Time { return t.ticker.C }
func (t systemSupervisorTicker) Stop()               { t.ticker.Stop() }

type SystemTickerFactory struct{}

func (SystemTickerFactory) NewTicker(interval time.Duration) SupervisorTicker {
	return systemSupervisorTicker{ticker: time.NewTicker(interval)}
}
