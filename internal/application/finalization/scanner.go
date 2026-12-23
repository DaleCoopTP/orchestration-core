package finalization

import (
	"context"
	"errors"
	"time"
)

type Ticker interface {
	C() <-chan time.Time
	Stop()
}

type TickerFactory interface{ NewTicker(time.Duration) Ticker }

type FailureReporter interface {
	ReportFailure(ctx context.Context, operation string, err error)
}

type Scanner struct {
	store     Store
	service   *Service
	policy    Policy
	workerID  string
	tickers   TickerFactory
	batchSize int
	reporter  FailureReporter
}

func (s *Scanner) SetFailureReporter(reporter FailureReporter) { s.reporter = reporter }

func (s *Scanner) report(ctx context.Context, operation string, err error) {
	if err != nil && ctx.Err() == nil && s.reporter != nil {
		s.reporter.ReportFailure(ctx, operation, err)
	}
}

func NewScanner(store Store, service *Service, policy Policy, workerID string, tickers TickerFactory, batchSize int) (*Scanner, error) {
	if store == nil || service == nil || policy.Validate() != nil || workerID == "" || tickers == nil || batchSize <= 0 {
		return nil, ErrInvalidPolicy
	}
	return &Scanner{store: store, service: service, policy: policy, workerID: workerID, tickers: tickers, batchSize: batchSize}, nil
}

func (s *Scanner) Run(ctx context.Context) error {
	ticker := s.tickers.NewTicker(s.policy.ScannerInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
			if ctx.Err() != nil {
				return nil
			}
			s.report(ctx, "finalization_scan", s.Tick(ctx))
		}
	}
}

func (s *Scanner) Tick(ctx context.Context) error {
	for count := 0; count < s.batchSize && ctx.Err() == nil; count++ {
		lease, found, err := s.store.Acquire(ctx, s.workerID, s.policy)
		if err != nil {
			return err
		}
		if !found {
			return nil
		}
		operationCtx, cancel := context.WithTimeout(ctx, s.policy.OperationDeadline)
		err = s.service.Process(operationCtx, lease)
		cancel()
		if err != nil && ctx.Err() != nil {
			return nil
		}
		if !errors.Is(err, ErrLeaseLost) {
			s.report(ctx, "finalization", err)
		}
	}
	return nil
}

type systemTicker struct{ ticker *time.Ticker }

func (t systemTicker) C() <-chan time.Time { return t.ticker.C }
func (t systemTicker) Stop()               { t.ticker.Stop() }

type SystemTickerFactory struct{}

func (SystemTickerFactory) NewTicker(interval time.Duration) Ticker {
	return systemTicker{ticker: time.NewTicker(interval)}
}
