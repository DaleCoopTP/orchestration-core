// Package http implements strict JSON inference transports using net/http.
package http

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/inference"
)

const DefaultTimeout = 5 * time.Second

// maxIdleConnections matches the largest accepted worker concurrency.
const maxIdleConnections = 1024

const DefaultBodyLimit int64 = 64 << 10

type Config struct {
	Endpoint   string
	Credential string
	Timeout    time.Duration
	BodyLimit  int64
	Client     *http.Client
}

func (c Config) validate() error {
	endpoint, err := url.ParseRequestURI(c.Endpoint)
	if c.Endpoint == "" || err != nil || endpoint.Scheme == "" || endpoint.Host == "" || c.Timeout <= 0 || c.BodyLimit <= 0 {
		return fmt.Errorf("%w: HTTP adapter configuration", inference.ErrConfiguration)
	}
	return nil
}

type Adapter struct{ config Config }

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
	if config.BodyLimit == 0 {
		config.BodyLimit = DefaultBodyLimit
	}
	if config.Client == nil {
		config.Client = &http.Client{Transport: newTransport()}
	}
	if err := config.validate(); err != nil {
		return Adapter{}, err
	}
	return Adapter{config}, nil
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
func (a Adapter) call(ctx context.Context, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return fmt.Errorf("%w: request encoding", inference.ErrInvalidRequest)
	}
	if int64(len(body)) > a.config.BodyLimit {
		return fmt.Errorf("%w: request body", inference.ErrInvalidRequest)
	}
	ctx, cancel := context.WithTimeout(ctx, a.config.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.config.Endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("%w: request", inference.ErrConfiguration)
	}
	req.Header.Set("Content-Type", "application/json")
	if a.config.Credential != "" {
		req.Header.Set("Authorization", "Bearer "+a.config.Credential)
	}
	resp, err := a.config.Client.Do(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return inference.ErrTimeout
		}
		if ctx.Err() != nil {
			return fmt.Errorf("%w: %v", inference.ErrCancelled, ctx.Err())
		}
		return inference.ErrRemoteFailure
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, a.config.BodyLimit+1))
	if err != nil {
		return inference.ErrRemoteFailure
	}
	if int64(len(data)) > a.config.BodyLimit {
		return inference.ErrResponseTooLarge
	}
	if resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return inference.ErrRemoteFailure
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return inference.ErrRemoteRejected
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return inference.ErrInvalidRemote
	}
	if dec.Decode(&struct{}{}) != io.EOF {
		return inference.ErrInvalidRemote
	}
	return nil
}
