package upstream

import (
	"testing"
	"time"
)

type clock struct{ now time.Time }

func newPool(t *testing.T, size int) (*Pool, *clock, *[]bool) {
	t.Helper()
	c := &clock{now: time.Unix(1_000, 0)}
	var transitions []bool
	pool, err := New(Config{
		Size: size, FailureThreshold: 3, OpenFor: 10 * time.Second, Now: func() time.Time { return c.now },
		OnBreaker: func(_ int, open bool) { transitions = append(transitions, open) },
	})
	if err != nil {
		t.Fatal(err)
	}
	return pool, c, &transitions
}

func acquire(t *testing.T, pool *Pool, tried Tried) *Call {
	t.Helper()
	call, ok := pool.Acquire(tried)
	if !ok {
		t.Fatal("no endpoint available")
	}
	return call
}

func TestPoolPrefersTheLeastLoadedEndpoint(t *testing.T) {
	pool, _, _ := newPool(t, 3)
	counts := map[int]int{}
	for range 30 {
		counts[acquire(t, pool, nil).Endpoint]++
	}
	for endpoint := range 3 {
		if counts[endpoint] != 10 {
			t.Fatalf("calls in flight = %v, want an even split", counts)
		}
	}
	if call := acquire(t, pool, Tried{0: true, 2: true}); call.Endpoint != 1 {
		t.Fatalf("endpoint = %d, want the only one not tried", call.Endpoint)
	}
	if _, ok := pool.Acquire(Tried{0: true, 1: true, 2: true}); ok {
		t.Fatal("a tried endpoint was reused")
	}
	if _, ok := pool.Wait(Tried{0: true, 1: true, 2: true}); ok {
		t.Fatal("Wait found an endpoint although all were tried")
	}
}

func TestBreakerOpensProbesOnceAndCloses(t *testing.T) {
	pool, c, transitions := newPool(t, 1)
	stale := acquire(t, pool, nil)
	for range 3 {
		acquire(t, pool, nil).Done(Failed, 0)
	}
	if _, ok := pool.Acquire(nil); ok {
		t.Fatal("open breaker accepted a call")
	}
	if wait, _ := pool.Wait(nil); wait != 10*time.Second {
		t.Fatalf("wait = %v", wait)
	}
	stale.Done(Alive, 0)
	if _, ok := pool.Acquire(nil); ok {
		t.Fatal("a call from before the outage closed the breaker")
	}

	c.now = c.now.Add(10 * time.Second)
	probe := acquire(t, pool, nil)
	if _, ok := pool.Acquire(nil); ok {
		t.Fatal("a second call joined the probe")
	}
	if wait, _ := pool.Wait(nil); wait != probePoll {
		t.Fatalf("wait during probe = %v", wait)
	}
	probe.Done(Failed, 0)
	if _, ok := pool.Acquire(nil); ok {
		t.Fatal("a failed probe closed the breaker")
	}

	c.now = c.now.Add(10 * time.Second)
	acquire(t, pool, nil).Done(Abandoned, 0)
	acquire(t, pool, nil).Done(Alive, 0)
	acquire(t, pool, nil)
	acquire(t, pool, nil)
	if got := *transitions; len(got) != 2 || !got[0] || got[1] {
		t.Fatalf("transitions = %v, want open then closed", got)
	}
}

func TestSuccessResetsConsecutiveFailures(t *testing.T) {
	pool, _, transitions := newPool(t, 1)
	for range 5 {
		acquire(t, pool, nil).Done(Failed, 0)
		acquire(t, pool, nil).Done(Failed, 0)
		acquire(t, pool, nil).Done(Alive, 0)
	}
	if len(*transitions) != 0 {
		t.Fatal("scattered failures opened the breaker")
	}
}

func TestThrottlingCoolsDownOneEndpointWithoutOpeningIt(t *testing.T) {
	pool, c, transitions := newPool(t, 2)
	throttled := acquire(t, pool, Tried{1: true})
	throttled.Done(Throttled, 7*time.Second)
	for range 5 {
		if call := acquire(t, pool, nil); call.Endpoint != 1 {
			t.Fatal("a cooling endpoint received a call")
		}
	}
	if wait, _ := pool.Wait(Tried{1: true}); wait != 7*time.Second {
		t.Fatalf("cooldown = %v", wait)
	}
	c.now = c.now.Add(7 * time.Second)
	if call := acquire(t, pool, nil); call.Endpoint != 0 {
		t.Fatal("the idle endpoint was not used after its cooldown")
	}
	if len(*transitions) != 0 {
		t.Fatal("throttling moved the breaker")
	}
	acquire(t, pool, Tried{1: true}).Done(Throttled, time.Hour)
	if wait, _ := pool.Wait(Tried{1: true}); wait != maxCooldown {
		t.Fatalf("cooldown = %v, want the cap", wait)
	}
}
