package recovery

import (
	"context"
	"errors"
	"time"
)

var ErrSupervisorOperational = errors.New("recovery supervisor operational failure")

type Reaper interface {
	ReapExpired(context.Context) (ReapSummary, error)
}

type SupervisorTicker interface {
	C() <-chan time.Time
	Stop()
}

type SupervisorTickerFactory interface {
	NewTicker(time.Duration) SupervisorTicker
}

type Supervisor struct {
	policy  Policy
	tickers SupervisorTickerFactory
	reaper  Reaper
}

func NewSupervisor(policy Policy, tickers SupervisorTickerFactory, reaper Reaper) (*Supervisor, error) {
	if policy.Validate() != nil || tickers == nil || reaper == nil {
		return nil, ErrInvalidPolicy
	}
	return &Supervisor{policy: policy, tickers: tickers, reaper: reaper}, nil
}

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
			if _, err := s.reaper.ReapExpired(ctx); err != nil {
				return ErrSupervisorOperational
			}
		}
	}
}

type systemSupervisorTicker struct{ ticker *time.Ticker }

func (t systemSupervisorTicker) C() <-chan time.Time { return t.ticker.C }
func (t systemSupervisorTicker) Stop()               { t.ticker.Stop() }

type SystemTickerFactory struct{}

func (SystemTickerFactory) NewTicker(interval time.Duration) SupervisorTicker {
	return systemSupervisorTicker{ticker: time.NewTicker(interval)}
}
