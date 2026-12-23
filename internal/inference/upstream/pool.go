// Package upstream balances calls between interchangeable model endpoints. Each
// endpoint has a circuit breaker for failures and a cooldown for throttling.
package upstream

import (
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

var ErrInvalidConfiguration = errors.New("invalid upstream configuration")

type Outcome int

const (
	// Alive means the endpoint answered, whether or not the answer was useful.
	Alive Outcome = iota
	// Failed means it did not answer in time or reported a server error.
	Failed
	// Throttled means it asked for a pause.
	Throttled
	// Abandoned means the caller gave up, which says nothing about the endpoint.
	Abandoned
)

const (
	// probePoll is the pause while another call is testing a recovering endpoint.
	probePoll       = 100 * time.Millisecond
	defaultCooldown = time.Second
	maxCooldown     = time.Minute
)

type Config struct {
	Size int
	// FailureThreshold is the number of consecutive failures that opens a breaker.
	FailureThreshold int
	// OpenFor is how long an open breaker rejects calls before one probe.
	OpenFor time.Duration
	// OnBreaker is called with the lock held whenever a breaker opens or closes.
	OnBreaker func(endpoint int, open bool)
	Now       func() time.Time
}

type endpoint struct {
	inFlight  int
	failures  int
	open      bool
	probing   bool
	openUntil time.Time
	coolUntil time.Time
}

type Pool struct {
	mu        sync.Mutex
	config    Config
	endpoints []endpoint
}

func New(config Config) (*Pool, error) {
	if config.Size < 1 || config.FailureThreshold < 1 || config.OpenFor <= 0 {
		return nil, ErrInvalidConfiguration
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	return &Pool{config: config, endpoints: make([]endpoint, config.Size)}, nil
}

// Tried marks endpoints that already failed the current call.
type Tried map[int]bool

// Wait reports how long until some endpoint outside tried accepts a call. It
// returns false when every endpoint has been tried.
func (p *Pool) Wait(tried Tried) (time.Duration, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.config.Now()
	shortest, found := time.Duration(0), false
	for index := range p.endpoints {
		if tried[index] {
			continue
		}
		if wait := p.endpoints[index].wait(now); !found || wait < shortest {
			shortest, found = wait, true
		}
	}
	return shortest, found
}

func (e *endpoint) wait(now time.Time) time.Duration {
	wait := max(e.coolUntil.Sub(now), 0)
	if e.open {
		wait = max(wait, e.openUntil.Sub(now))
		if e.probing {
			wait = max(wait, probePoll)
		}
	}
	return wait
}

// Acquire picks the available endpoint with the fewest calls in flight, at
// random between equals. A recovering endpoint gets one probe at a time.
func (p *Pool) Acquire(tried Tried) (*Call, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.config.Now()
	best, ties := -1, 0
	for index := range p.endpoints {
		candidate := &p.endpoints[index]
		if tried[index] || candidate.wait(now) > 0 {
			continue
		}
		switch {
		case best < 0 || candidate.inFlight < p.endpoints[best].inFlight:
			best, ties = index, 1
		case candidate.inFlight == p.endpoints[best].inFlight:
			ties++
			if rand.IntN(ties) == 0 {
				best = index
			}
		}
	}
	if best < 0 {
		return nil, false
	}
	chosen := &p.endpoints[best]
	chosen.inFlight++
	call := &Call{pool: p, Endpoint: best, probe: chosen.open}
	chosen.probing = chosen.probing || call.probe
	return call, true
}

type Call struct {
	Endpoint int
	pool     *Pool
	probe    bool
}

// Done records the outcome. It must be called exactly once. retryAfter is used
// only for Throttled; zero means the endpoint gave no hint.
func (c *Call) Done(outcome Outcome, retryAfter time.Duration) {
	p := c.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	target := &p.endpoints[c.Endpoint]
	now := p.config.Now()
	target.inFlight--
	if c.probe {
		target.probing = false
	}
	if outcome == Throttled {
		if retryAfter <= 0 {
			retryAfter = defaultCooldown
		}
		if until := now.Add(min(retryAfter, maxCooldown)); until.After(target.coolUntil) {
			target.coolUntil = until
		}
	}
	// Calls that started before the breaker opened do not decide its state.
	if target.open && !c.probe {
		return
	}
	switch outcome {
	case Alive, Throttled:
		target.failures = 0
		if target.open {
			target.open = false
			p.notify(c.Endpoint, false)
		}
	case Failed:
		target.failures++
		if target.open || target.failures >= p.config.FailureThreshold {
			opened := !target.open
			target.open, target.openUntil = true, now.Add(p.config.OpenFor)
			if opened {
				p.notify(c.Endpoint, true)
			}
		}
	}
}

func (p *Pool) notify(endpoint int, open bool) {
	if p.config.OnBreaker != nil {
		p.config.OnBreaker(endpoint, open)
	}
}
