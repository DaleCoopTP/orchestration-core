// Package ratelimit spaces calls evenly across every process that shares a
// store, without polling: each call reserves a time slot and waits for it.
package ratelimit

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

var (
	ErrInvalidConfiguration = errors.New("invalid rate limit configuration")
	ErrStorage              = errors.New("rate limit storage failure")
)

const (
	reserveTimeout = 5 * time.Second
	maxReservation = 1000
	maxPerSecond   = 100_000
)

// Store hands out consecutive slots. Reserve takes count slots spaced interval
// apart and returns the time until the first, measured on the store's clock. The
// result is negative when the limit has been idle for longer than idleCredit.
type Store interface {
	Reserve(ctx context.Context, name string, count int, interval, idleCredit time.Duration) (time.Duration, error)
}

type Shared struct {
	store    Store
	name     string
	interval time.Duration
	credit   time.Duration

	mu       sync.Mutex
	waiting  []chan reservation
	flushing bool
}

type reservation struct {
	at  time.Time
	err error
}

// New limits name to perSecond calls. After an idle period up to a tenth of a
// second's worth of calls may start together.
func New(store Store, name string, perSecond float64) (*Shared, error) {
	if store == nil || name == "" || math.IsNaN(perSecond) || perSecond <= 0 || perSecond > maxPerSecond {
		return nil, ErrInvalidConfiguration
	}
	interval := time.Duration(float64(time.Second) / perSecond)
	burst := max(math.Ceil(perSecond/10), 1)
	return &Shared{store: store, name: name, interval: interval, credit: time.Duration(burst-1) * interval}, nil
}

// Wait blocks until the caller's slot. A slot whose caller gives up is lost.
func (s *Shared) Wait(ctx context.Context) error {
	ready := make(chan reservation, 1)
	s.mu.Lock()
	s.waiting = append(s.waiting, ready)
	if !s.flushing {
		s.flushing = true
		go s.flush()
	}
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case slot := <-ready:
		if slot.err != nil {
			return slot.err
		}
		timer := time.NewTimer(time.Until(slot.at))
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
}

// flush reserves slots for everyone waiting with one store call at a time, so a
// busy process costs the store one update per round trip and not one per call.
func (s *Shared) flush() {
	for {
		s.mu.Lock()
		count := min(len(s.waiting), maxReservation)
		if count == 0 {
			s.flushing = false
			s.mu.Unlock()
			return
		}
		batch := s.waiting[:count:count]
		s.waiting = s.waiting[count:]
		s.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), reserveTimeout)
		first, err := s.store.Reserve(ctx, s.name, count, s.interval, s.credit)
		cancel()
		now := time.Now()
		for index, ready := range batch {
			ready <- reservation{at: now.Add(first + time.Duration(index)*s.interval), err: err}
		}
	}
}
