package recovery

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestSupervisorRunsReaperAndStopsCleanly(t *testing.T) {
	ticker := &supervisorFakeTicker{ticks: make(chan time.Time, 1), stopped: make(chan struct{})}
	factory := supervisorTickerFactory{ticker: ticker}
	reaper := &supervisorReaper{called: make(chan struct{}, 1)}
	supervisor, err := NewSupervisor(DefaultPolicy(), factory, reaper)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- supervisor.Run(ctx) }()
	ticker.ticks <- time.Now()
	<-reaper.called
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("supervisor shutdown: %v", err)
	}
	select {
	case <-ticker.stopped:
	default:
		t.Fatal("supervisor ticker was not stopped")
	}
}

type supervisorFakeTicker struct {
	ticks   chan time.Time
	stopped chan struct{}
	once    sync.Once
}

func (t *supervisorFakeTicker) C() <-chan time.Time { return t.ticks }
func (t *supervisorFakeTicker) Stop()               { t.once.Do(func() { close(t.stopped) }) }

type supervisorTickerFactory struct{ ticker *supervisorFakeTicker }

func (f supervisorTickerFactory) NewTicker(time.Duration) SupervisorTicker { return f.ticker }

type supervisorReaper struct{ called chan struct{} }

func (r *supervisorReaper) ReapExpired(context.Context) (ReapSummary, error) {
	r.called <- struct{}{}
	return ReapSummary{}, nil
}

func TestSupervisorKeepsReapingAfterStorageFailure(t *testing.T) {
	ticker := &supervisorFakeTicker{ticks: make(chan time.Time, 1), stopped: make(chan struct{})}
	reaper := &failingReaper{called: make(chan struct{}, 2)}
	supervisor, err := NewSupervisor(DefaultPolicy(), supervisorTickerFactory{ticker: ticker}, reaper)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	reported := make(chan string, 2)
	supervisor.SetFailureReporter(reporterFunc(func(operation string) { reported <- operation }))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- supervisor.Run(ctx) }()
	for range 2 {
		ticker.ticks <- time.Now()
		<-reaper.called
		if operation := <-reported; operation != "lease_reaper" {
			t.Fatalf("reported operation = %s", operation)
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("supervisor stopped with %v", err)
	}
}

type failingReaper struct{ called chan struct{} }

func (r *failingReaper) ReapExpired(context.Context) (ReapSummary, error) {
	r.called <- struct{}{}
	return ReapSummary{}, ErrStorage
}

type reporterFunc func(string)

func (f reporterFunc) ReportFailure(_ context.Context, operation string, _ error) { f(operation) }
