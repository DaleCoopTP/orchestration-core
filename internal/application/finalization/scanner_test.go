package finalization

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestScannerCancellationStopsTicker(t *testing.T) {
	store := &scannerStore{}
	service, _ := NewService(store, DefaultPolicy())
	ticker := &fakeTicker{events: make(chan time.Time)}
	scanner, err := NewScanner(store, service, DefaultPolicy(), "worker", fakeTickerFactory{ticker}, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- scanner.Run(ctx) }()
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !ticker.stopped {
		t.Fatal("ticker was not stopped")
	}
}

type scannerStore struct{}

func (*scannerStore) Acquire(context.Context, string, Policy) (Lease, bool, error) {
	return Lease{}, false, nil
}
func (*scannerStore) AcquireRun(context.Context, uuid.UUID, string, Policy) (Lease, bool, error) {
	return Lease{}, false, nil
}
func (*scannerStore) LoadSnapshot(context.Context, Lease) (Snapshot, error) {
	return Snapshot{}, ErrStorage
}
func (*scannerStore) CommitResult(context.Context, Lease, Result) error         { return nil }
func (*scannerStore) ScheduleRetry(context.Context, Lease, time.Duration) error { return nil }

type fakeTicker struct {
	events  chan time.Time
	stopped bool
}

func (t *fakeTicker) C() <-chan time.Time { return t.events }
func (t *fakeTicker) Stop()               { t.stopped = true }

type fakeTickerFactory struct{ ticker *fakeTicker }

func (f fakeTickerFactory) NewTicker(time.Duration) Ticker { return f.ticker }
