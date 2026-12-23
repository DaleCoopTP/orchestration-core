// Package http implements strict JSON inference transports using net/http.
package http

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/upstream"
)

const DefaultTimeout = 5 * time.Second

// maxIdleConnections matches the largest accepted worker concurrency.
const maxIdleConnections = 1024

const DefaultBodyLimit int64 = 64 << 10

// DefaultMaxWait bounds how long a call waits for throttled or failing endpoints
// to recover before the task is handed back for a later retry.
const DefaultMaxWait = 30 * time.Second

const (
	breakerFailures = 5
	breakerOpenFor  = 5 * time.Second
	maxRetryAfter   = 5 * time.Minute
)

// Limiter delays a call until the shared rate limit allows it.
type Limiter interface {
	Wait(context.Context) error
}

type Observer interface {
	ObserveCall(outcome string)
	ObserveLimitWait(time.Duration)
	SetBreakerOpen(endpoint int, open bool)
}

type Config struct {
	// Endpoints are interchangeable: calls are balanced between them.
	Endpoints  []string
	Credential string
	// Timeout bounds one request; a call may make one request per endpoint.
	Timeout   time.Duration
	MaxWait   time.Duration
	BodyLimit int64
	Client    *http.Client
	Limiter   Limiter
	Observer  Observer
}

func (c Config) validate() error {
	invalid := len(c.Endpoints) == 0 || c.Timeout <= 0 || c.MaxWait <= 0 || c.BodyLimit <= 0
	for _, value := range c.Endpoints {
		endpoint, err := url.ParseRequestURI(value)
		invalid = invalid || err != nil || endpoint.Scheme == "" || endpoint.Host == ""
	}
	if invalid {
		return fmt.Errorf("%w: HTTP adapter configuration", inference.ErrConfiguration)
	}
	return nil
}

type Adapter struct {
	config Config
	pool   *upstream.Pool
}

// newTransport keeps one idle connection per concurrent call. The default of two
// per host would open a new connection for almost every call of a busy worker.
func newTransport() http.RoundTripper {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 0
	transport.MaxIdleConnsPerHost = maxIdleConnections
	return transport
}

func New(config Config) (Adapter, error) {
	if config.Timeout == 0 {
		config.Timeout = DefaultTimeout
	}
	if config.MaxWait == 0 {
		config.MaxWait = DefaultMaxWait
	}
	if config.BodyLimit == 0 {
		config.BodyLimit = DefaultBodyLimit
	}
	if config.Client == nil {
		config.Client = &http.Client{Transport: newTransport()}
	}
	if err := config.validate(); err != nil {
		return Adapter{}, err
	}
	poolConfig := upstream.Config{Size: len(config.Endpoints), FailureThreshold: breakerFailures, OpenFor: breakerOpenFor}
	if config.Observer != nil {
		poolConfig.OnBreaker = config.Observer.SetBreakerOpen
	}
	pool, err := upstream.New(poolConfig)
	if err != nil {
		return Adapter{}, fmt.Errorf("%w: HTTP adapter endpoints", inference.ErrConfiguration)
	}
	return Adapter{config: config, pool: pool}, nil
}
func (a Adapter) Simulate(ctx context.Context, q inference.SimulatorRequest) (inference.SimulatorResponse, error) {
	if err := q.Validate(); err != nil {
		return inference.SimulatorResponse{}, err
	}
	var out inference.SimulatorResponse
	err := a.call(ctx, q, &out)
	if err != nil {
		return inference.SimulatorResponse{}, err
	}
	if err := out.ValidateFor(q); err != nil {
		return inference.SimulatorResponse{}, err
	}
	return out, nil
}
func (a Adapter) Reply(ctx context.Context, q inference.ClientRequest) (inference.ClientResponse, error) {
	if err := q.Validate(); err != nil {
		return inference.ClientResponse{}, err
	}
	var out inference.ClientResponse
	err := a.call(ctx, q, &out)
	if err != nil {
		return inference.ClientResponse{}, err
	}
	if err := out.ValidateFor(q); err != nil {
		return inference.ClientResponse{}, err
	}
	return out, nil
}
func (a Adapter) Judge(ctx context.Context, q inference.JudgeRequest) (inference.JudgeResponse, error) {
	if err := q.Validate(); err != nil {
		return inference.JudgeResponse{}, err
	}
	var out inference.JudgeResponse
	err := a.call(ctx, q, &out)
	if err != nil {
		return inference.JudgeResponse{}, err
	}
	if err := out.ValidateFor(q); err != nil {
		return inference.JudgeResponse{}, err
	}
	return out, nil
}

// call sends one logical request. A failed endpoint is replaced by another one at
// once; throttled and failing endpoints are waited for, up to MaxWait.
func (a Adapter) call(ctx context.Context, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return fmt.Errorf("%w: request encoding", inference.ErrInvalidRequest)
	}
	if int64(len(body)) > a.config.BodyLimit {
		return fmt.Errorf("%w: request body", inference.ErrInvalidRequest)
	}
	tried := upstream.Tried{}
	lastFailure := inference.ErrRemoteFailure
	var giveUpAt time.Time
	for {
		wait, found := a.pool.Wait(tried)
		if !found {
			return lastFailure
		}
		if wait > 0 {
			now := time.Now()
			if giveUpAt.IsZero() {
				giveUpAt = now.Add(a.config.MaxWait)
			}
			if now.Add(wait).After(giveUpAt) {
				return &inference.UnavailableError{RetryAfter: wait}
			}
			// Waiters spread out so that they do not all return in one instant.
			if err := sleep(ctx, wait+rand.N(wait/4+10*time.Millisecond)); err != nil {
				return cancelled(err)
			}
			continue
		}
		if err := a.awaitLimit(ctx); err != nil {
			return err
		}
		attempt, ok := a.pool.Acquire(tried)
		if !ok {
			continue
		}
		result := a.send(ctx, a.config.Endpoints[attempt.Endpoint], body, out)
		attempt.Done(result.outcome, result.retryAfter)
		a.observeCall(result)
		switch result.outcome {
		case upstream.Failed:
			tried[attempt.Endpoint] = true
			lastFailure = result.err
		case upstream.Throttled:
			if giveUpAt.IsZero() {
				giveUpAt = time.Now().Add(a.config.MaxWait)
			}
		default:
			return result.err
		}
	}
}

func (a Adapter) awaitLimit(ctx context.Context) error {
	if a.config.Limiter == nil {
		return nil
	}
	startedAt := time.Now()
	if err := a.config.Limiter.Wait(ctx); err != nil {
		if ctx.Err() != nil {
			return cancelled(ctx.Err())
		}
		return fmt.Errorf("%w: rate limit", inference.ErrRemoteFailure)
	}
	if a.config.Observer != nil {
		a.config.Observer.ObserveLimitWait(time.Since(startedAt))
	}
	return nil
}

func (a Adapter) observeCall(result sendResult) {
	if a.config.Observer == nil {
		return
	}
	outcome := "success"
	switch {
	case result.outcome == upstream.Abandoned:
		outcome = "cancelled"
	case result.outcome == upstream.Throttled:
		outcome = "throttled"
	case errors.Is(result.err, inference.ErrTimeout):
		outcome = "timeout"
	case result.outcome == upstream.Failed:
		outcome = "failed"
	case result.err != nil:
		outcome = "rejected"
	}
	a.config.Observer.ObserveCall(outcome)
}

type sendResult struct {
	outcome    upstream.Outcome
	retryAfter time.Duration
	err        error
}

func (a Adapter) send(ctx context.Context, endpoint string, body []byte, out any) sendResult {
	ctx, cancel := context.WithTimeout(ctx, a.config.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return sendResult{outcome: upstream.Abandoned, err: fmt.Errorf("%w: request", inference.ErrConfiguration)}
	}
	req.Header.Set("Content-Type", "application/json")
	if a.config.Credential != "" {
		req.Header.Set("Authorization", "Bearer "+a.config.Credential)
	}
	resp, err := a.config.Client.Do(req)
	if err != nil {
		return transportFailure(ctx)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, a.config.BodyLimit+1))
	if err != nil {
		return transportFailure(ctx)
	}
	if int64(len(data)) > a.config.BodyLimit {
		return sendResult{err: inference.ErrResponseTooLarge}
	}
	retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
	switch {
	case resp.StatusCode == http.StatusTooManyRequests,
		resp.StatusCode == http.StatusServiceUnavailable && retryAfter > 0:
		return sendResult{outcome: upstream.Throttled, retryAfter: retryAfter, err: inference.ErrRemoteFailure}
	case resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode >= 500:
		return sendResult{outcome: upstream.Failed, err: inference.ErrRemoteFailure}
	case resp.StatusCode < 200 || resp.StatusCode > 299:
		return sendResult{err: inference.ErrRemoteRejected}
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return sendResult{err: inference.ErrInvalidRemote}
	}
	if dec.Decode(&struct{}{}) != io.EOF {
		return sendResult{err: inference.ErrInvalidRemote}
	}
	return sendResult{}
}

func transportFailure(ctx context.Context) sendResult {
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return sendResult{outcome: upstream.Failed, err: inference.ErrTimeout}
	case ctx.Err() != nil:
		return sendResult{outcome: upstream.Abandoned, err: cancelled(ctx.Err())}
	default:
		return sendResult{outcome: upstream.Failed, err: inference.ErrRemoteFailure}
	}
}

func cancelled(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return inference.ErrTimeout
	}
	return fmt.Errorf("%w: %v", inference.ErrCancelled, err)
}

// parseRetryAfter accepts both header forms: seconds and an HTTP date.
func parseRetryAfter(value string, now time.Time) time.Duration {
	if value == "" {
		return 0
	}
	var delay time.Duration
	if seconds, err := strconv.ParseInt(value, 10, 32); err == nil {
		delay = time.Duration(seconds) * time.Second
	} else if date, err := http.ParseTime(value); err == nil {
		delay = date.Sub(now)
	}
	return min(max(delay, 0), maxRetryAfter)
}

func sleep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
