package http_test

import (
	"context"
	"encoding/json"
	"errors"
	stdhttp "net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/deterministic"
	adapter "github.com/DaleCoopTP/orchestration-core/internal/inference/http"
)

type model struct {
	*httptest.Server
	calls atomic.Int64
	// refuse returns true after writing an error response.
	refuse atomic.Pointer[func(stdhttp.ResponseWriter, int64) bool]
}

func newModel(t *testing.T) *model {
	t.Helper()
	m := &model{}
	m.Server = httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		call := m.calls.Add(1)
		if refuse := m.refuse.Load(); refuse != nil && (*refuse)(w, call) {
			return
		}
		var q inference.ClientRequest
		_ = json.NewDecoder(r.Body).Decode(&q)
		response, _ := deterministic.Adapters{}.Reply(r.Context(), q)
		_ = json.NewEncoder(w).Encode(response)
	}))
	t.Cleanup(m.Close)
	return m
}

func (m *model) failWith(refuse func(stdhttp.ResponseWriter, int64) bool) { m.refuse.Store(&refuse) }

type observer struct {
	mu       sync.Mutex
	outcomes map[string]int
	open     map[int]bool
}

func newObserver() *observer { return &observer{outcomes: map[string]int{}, open: map[int]bool{}} }

func (o *observer) ObserveCall(outcome string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.outcomes[outcome]++
}
func (o *observer) ObserveLimitWait(time.Duration) {}
func (o *observer) SetBreakerOpen(endpoint int, open bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.open[endpoint] = open
}

func TestFailingEndpointIsReplacedAndThenBypassed(t *testing.T) {
	broken, healthy, seen := newModel(t), newModel(t), newObserver()
	broken.failWith(func(w stdhttp.ResponseWriter, _ int64) bool {
		w.WriteHeader(stdhttp.StatusBadGateway)
		return true
	})
	a, err := adapter.New(adapter.Config{Endpoints: []string{broken.URL, healthy.URL}, Observer: seen})
	if err != nil {
		t.Fatal(err)
	}
	for range 100 {
		if _, err := a.Reply(context.Background(), request()); err != nil {
			t.Fatalf("a healthy endpoint was available: %v", err)
		}
	}
	if got := broken.calls.Load(); got != 5 {
		t.Fatalf("calls to the broken endpoint = %d, want 5 before its breaker opens", got)
	}
	if !seen.open[0] || seen.open[1] || seen.outcomes["success"] != 100 || seen.outcomes["failed"] != 5 {
		t.Fatalf("observed %v, open %v", seen.outcomes, seen.open)
	}
}

func TestRetryAfterIsHonouredWithinOneCall(t *testing.T) {
	m := newModel(t)
	m.failWith(func(w stdhttp.ResponseWriter, call int64) bool {
		if call > 1 {
			return false
		}
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(stdhttp.StatusTooManyRequests)
		return true
	})
	a, _ := adapter.New(adapter.Config{Endpoints: []string{m.URL}})
	startedAt := time.Now()
	if _, err := a.Reply(context.Background(), request()); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(startedAt); elapsed < time.Second || m.calls.Load() != 2 {
		t.Fatalf("%d calls in %v", m.calls.Load(), elapsed)
	}
}

func TestLongThrottlingIsReturnedWithItsDelay(t *testing.T) {
	m := newModel(t)
	m.failWith(func(w stdhttp.ResponseWriter, _ int64) bool {
		w.Header().Set("Retry-After", time.Now().Add(40*time.Second).UTC().Format(stdhttp.TimeFormat))
		w.WriteHeader(stdhttp.StatusServiceUnavailable)
		return true
	})
	a, _ := adapter.New(adapter.Config{Endpoints: []string{m.URL}, MaxWait: 100 * time.Millisecond})
	_, err := a.Reply(context.Background(), request())
	var unavailable *inference.UnavailableError
	if !errors.As(err, &unavailable) || !errors.Is(err, inference.ErrRemoteFailure) ||
		unavailable.RetryAfter < 30*time.Second || unavailable.RetryAfter > 40*time.Second {
		t.Fatalf("error = %v (%+v)", err, unavailable)
	}
	if m.calls.Load() != 1 {
		t.Fatalf("calls during the pause = %d", m.calls.Load())
	}
}

type limiterFunc func(context.Context) error

func (f limiterFunc) Wait(ctx context.Context) error { return f(ctx) }

func TestEveryRequestTakesALimiterSlot(t *testing.T) {
	first, second := newModel(t), newModel(t)
	refuse := func(w stdhttp.ResponseWriter, _ int64) bool {
		w.WriteHeader(stdhttp.StatusInternalServerError)
		return true
	}
	first.failWith(refuse)
	second.failWith(refuse)
	slots := 0
	a, _ := adapter.New(adapter.Config{Endpoints: []string{first.URL, second.URL}, Limiter: limiterFunc(func(context.Context) error { slots++; return nil })})
	if _, err := a.Reply(context.Background(), request()); !errors.Is(err, inference.ErrRemoteFailure) || slots != 2 {
		t.Fatalf("slots = %d, error = %v", slots, err)
	}
	a, _ = adapter.New(adapter.Config{Endpoints: []string{first.URL}, Limiter: limiterFunc(func(context.Context) error { return errors.New("database down") })})
	calls := first.calls.Load()
	if _, err := a.Reply(context.Background(), request()); !errors.Is(err, inference.ErrRemoteFailure) || first.calls.Load() != calls {
		t.Fatalf("a failed limiter let the call through or failed the task for good: %v", err)
	}
}
