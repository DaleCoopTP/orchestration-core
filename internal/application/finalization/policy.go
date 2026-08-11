package finalization

import "time"

type Policy struct {
	OperationDeadline time.Duration
	LeaseDuration     time.Duration
	ScannerInterval   time.Duration
	RetryBase         time.Duration
	RetryCap          time.Duration
	MaxAttempts       int
}

func DefaultPolicy() Policy {
	return Policy{
		OperationDeadline: 30 * time.Second,
		LeaseDuration:     120 * time.Second,
		ScannerInterval:   5 * time.Second,
		RetryBase:         5 * time.Second,
		RetryCap:          time.Minute,
		MaxAttempts:       3,
	}
}

func (p Policy) Validate() error {
	if p.OperationDeadline <= 0 || p.LeaseDuration <= p.OperationDeadline || p.ScannerInterval <= 0 ||
		p.RetryBase <= 0 || p.RetryCap < p.RetryBase || p.MaxAttempts <= 0 {
		return ErrInvalidPolicy
	}
	return nil
}

func (p Policy) RetryDelay(attempt int) (time.Duration, error) {
	if err := p.Validate(); err != nil || attempt <= 0 || attempt > p.MaxAttempts {
		return 0, ErrInvalidPolicy
	}
	delay := p.RetryBase
	for current := 1; current < attempt && delay < p.RetryCap; current++ {
		if delay > p.RetryCap/2 {
			delay = p.RetryCap
			break
		}
		delay *= 2
	}
	if delay > p.RetryCap {
		delay = p.RetryCap
	}
	return delay, nil
}
