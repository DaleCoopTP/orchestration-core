package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

type submitter struct {
	url    string
	apiKey string
	body   []byte
	client *http.Client
	// rejected counts 429 answers; each is retried after Retry-After.
	rejected atomic.Int64
}

var errRejected = errors.New("run queue is full")

func newSubmitter(api, apiKey, profile string, samples int) *submitter {
	body, _ := json.Marshal(map[string]any{
		"profile":      map[string]string{"key": profile, "version": "1"},
		"sample_count": samples,
	})
	return &submitter{
		url: strings.TrimRight(api, "/") + "/v1/runs", apiKey: apiKey, body: body,
		client: &http.Client{Timeout: 30 * time.Second},
	}
}

// submit creates count runs with idempotency keys derived from batch.
func (s *submitter) submit(ctx context.Context, batch string, count, workers int) ([]uuid.UUID, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ids := make([]uuid.UUID, count)
	failures := make([]error, count)
	next := make(chan int)
	var group sync.WaitGroup
	for range min(workers, count) {
		group.Go(func() {
			for index := range next {
				if ids[index], failures[index] = s.create(ctx, fmt.Sprintf("load-%s-%d", batch, index)); failures[index] != nil {
					cancel()
				}
			}
		})
	}
	for index := range count {
		next <- index
	}
	close(next)
	group.Wait()
	return ids, errors.Join(failures...)
}

// create retries while the queue is full, as a well-behaved client would.
func (s *submitter) create(ctx context.Context, key string) (uuid.UUID, error) {
	for {
		id, pause, err := s.post(ctx, key)
		if !errors.Is(err, errRejected) {
			return id, err
		}
		s.rejected.Add(1)
		select {
		case <-ctx.Done():
			return uuid.Nil, ctx.Err()
		case <-time.After(pause):
		}
	}
}

func (s *submitter) post(ctx context.Context, key string) (uuid.UUID, time.Duration, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(s.body))
	if err != nil {
		return uuid.Nil, 0, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-API-Key", s.apiKey)
	request.Header.Set("Idempotency-Key", key)
	response, err := s.client.Do(request)
	if err != nil {
		return uuid.Nil, 0, err
	}
	defer response.Body.Close()
	var created struct {
		ID uuid.UUID `json:"id"`
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 64<<10))
	if err != nil {
		return uuid.Nil, 0, err
	}
	if response.StatusCode == http.StatusTooManyRequests {
		seconds, err := strconv.Atoi(response.Header.Get("Retry-After"))
		if err != nil || seconds < 1 {
			return uuid.Nil, 0, errors.New("create run: status 429 without a usable Retry-After")
		}
		return uuid.Nil, time.Duration(seconds) * time.Second, errRejected
	}
	if response.StatusCode != http.StatusAccepted && response.StatusCode != http.StatusOK {
		return uuid.Nil, 0, fmt.Errorf("create run: status %d", response.StatusCode)
	}
	if err := json.Unmarshal(data, &created); err != nil || created.ID == uuid.Nil {
		return uuid.Nil, 0, errors.New("create run: unexpected response")
	}
	return created.ID, 0, nil
}
