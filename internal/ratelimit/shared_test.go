package ratelimit

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// memoryStore keeps the same bookkeeping as the PostgreSQL store.
type memoryStore struct {
	mu    sync.Mutex
	next  time.Time
	calls atomic.Int64
	delay time.Duration
	err   error
}

func (m *memoryStore) Reserve(_ context.Context, _ string, count int, interval, credit time.Duration) (time.Duration, error) {
	m.calls.Add(1)
	time.Sleep(m.delay)
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	first := m.next
	if earliest := now.Add(-credit); first.Before(earliest) {
		first = earliest
	}
	m.next = first.Add(time.Duration(count) * interval)
	return first.Sub(now), m.err
}

func TestProcessesShareOneLimitAndBatchReservations(t *testing.T) {
	store := &memoryStore{delay: 5 * time.Millisecond}
	const calls, perSecond = 120, 200
	var group sync.WaitGroup
	startedAt := time.Now()
	for range 2 {
		limiter, err := New(store, "model", perSecond)
		if err != nil {
			t.Fatal(err)
		}
		for range calls / 2 {
			group.Go(func() {
				if err := limiter.Wait(context.Background()); err != nil {
					t.Error(err)
				}
			})
		}
	}
	group.Wait()
	// 120 calls with a burst of 20 leave 100 calls to space at 200 per second.
	if elapsed := time.Since(startedAt); elapsed < 480*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("elapsed = %v, want about 500ms", elapsed)
	}
	if got := store.calls.Load(); got > 20 {
		t.Fatalf("store calls = %d for %d waits, want them batched", got, calls)
	}
}

func TestWaitStopsWithItsContextAndReportsStorage(t *testing.T) {
	store := &memoryStore{}
	limiter, _ := New(store, "model", 0.1)
	if err := limiter.Wait(context.Background()); err != nil {
		t.Fatalf("first call: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := limiter.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cancelled wait = %v", err)
	}
	store.err = ErrStorage
	if err := limiter.Wait(context.Background()); !errors.Is(err, ErrStorage) {
		t.Fatalf("storage failure = %v", err)
	}
	for _, rate := range []float64{0, -1, maxPerSecond + 1} {
		if _, err := New(store, "model", rate); !errors.Is(err, ErrInvalidConfiguration) {
			t.Fatalf("rate %v accepted", rate)
		}
	}
}
