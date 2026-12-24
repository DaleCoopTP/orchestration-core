package main

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
)

func TestQuantileInterpolatesInsideCumulativeBuckets(t *testing.T) {
	buckets := map[float64]uint64{1: 50, 2: 100, math.Inf(1): 100}
	for q, want := range map[float64]float64{.25: .5, .5: 1, .75: 1.5, .99: 1.98} {
		if got := quantile(q, buckets); math.Abs(got-want) > 1e-9 {
			t.Fatalf("quantile(%v) = %v, want %v", q, got, want)
		}
	}
	if got := quantile(.99, map[float64]uint64{1: 1, math.Inf(1): 100}); got != 1 {
		t.Fatalf("overflow quantile = %v, want the last finite bound", got)
	}
	if got := quantile(.5, nil); got != 0 {
		t.Fatalf("empty quantile = %v", got)
	}
}

func TestScrapeQueueWaitMergesWorkers(t *testing.T) {
	worker := func(body string) *httptest.Server {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) }))
		t.Cleanup(server.Close)
		return server
	}
	histogram := `# TYPE orchestration_core_worker_queue_wait_seconds histogram
orchestration_core_worker_queue_wait_seconds_bucket{role="judge",task_kind="judge",le="1"} 5
orchestration_core_worker_queue_wait_seconds_bucket{role="judge",task_kind="judge",le="+Inf"} 5
orchestration_core_worker_queue_wait_seconds_sum{role="judge",task_kind="judge"} 1
orchestration_core_worker_queue_wait_seconds_count{role="judge",task_kind="judge"} 5
`
	first, second, idle := worker(histogram), worker(histogram), worker("")
	got, err := scrapeQueueWait(context.Background(), []string{first.URL, second.URL, idle.URL})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got["judge"].P50 != .5 {
		t.Fatalf("queue wait = %+v", got)
	}
}

func TestSubmitWaitsWhileTheQueueIsFull(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"` + uuid.NewString() + `"}`))
	}))
	defer server.Close()
	client := newSubmitter(server.URL, "key", "synthetic-echo", 1)
	if _, err := client.submit(context.Background(), "batch", 1, 1); err != nil || client.rejected.Load() != 1 {
		t.Fatalf("rejected = %d, %v", client.rejected.Load(), err)
	}
}

func TestSubmitCreatesEveryRunOnceAndReportsRejection(t *testing.T) {
	var calls atomic.Int64
	status := http.StatusAccepted
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"id":"` + uuid.NewString() + `"}`))
	}))
	defer server.Close()
	client := newSubmitter(server.URL, "key", "synthetic-echo", 1)
	ids, err := client.submit(context.Background(), "batch", 20, 4)
	if err != nil || len(ids) != 20 || calls.Load() != 20 {
		t.Fatalf("submit = %d ids, %d calls, %v", len(ids), calls.Load(), err)
	}
	status = http.StatusUnprocessableEntity
	if _, err := client.submit(context.Background(), "batch", 3, 1); err == nil {
		t.Fatal("rejected submission was accepted")
	}
}
