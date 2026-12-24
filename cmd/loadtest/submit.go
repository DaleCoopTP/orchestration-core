package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

type submitter struct {
	url    string
	apiKey string
	body   []byte
	client *http.Client
}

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

func (s *submitter) create(ctx context.Context, key string) (uuid.UUID, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(s.body))
	if err != nil {
		return uuid.Nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-API-Key", s.apiKey)
	request.Header.Set("Idempotency-Key", key)
	response, err := s.client.Do(request)
	if err != nil {
		return uuid.Nil, err
	}
	defer response.Body.Close()
	var created struct {
		ID uuid.UUID `json:"id"`
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 64<<10))
	if err != nil {
		return uuid.Nil, err
	}
	if response.StatusCode != http.StatusAccepted && response.StatusCode != http.StatusOK {
		return uuid.Nil, fmt.Errorf("create run: status %d", response.StatusCode)
	}
	if err := json.Unmarshal(data, &created); err != nil || created.ID == uuid.Nil {
		return uuid.Nil, errors.New("create run: unexpected response")
	}
	return created.ID, nil
}
