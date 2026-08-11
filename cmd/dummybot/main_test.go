package main

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const validRequest = `{"protocol":"inference/v1","identity":{"run_id":"run","item_id":"item","dialogue_id":"dialogue","turn":1},"simulator_message":"hello","prior_pairs":null}`

func TestHandlerHealthAndDeterministicReply(t *testing.T) {
	h := handler()
	health := httptest.NewRecorder()
	h.ServeHTTP(health, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if health.Code != http.StatusOK {
		t.Fatalf("health: %d", health.Code)
	}
	first := httptest.NewRecorder()
	firstRequest := httptest.NewRequest(http.MethodPost, "/v1/reply", strings.NewReader(validRequest))
	firstRequest.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(first, firstRequest)
	second := httptest.NewRecorder()
	secondRequest := httptest.NewRequest(http.MethodPost, "/v1/reply", strings.NewReader(validRequest))
	secondRequest.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(second, secondRequest)
	if first.Code != http.StatusOK || first.Body.String() != second.Body.String() {
		t.Fatalf("responses: %d %d", first.Code, second.Code)
	}
}

func TestHandlerRejectsInvalidAndOversizedRequests(t *testing.T) {
	h := handler()
	invalid := httptest.NewRecorder()
	invalidRequest := httptest.NewRequest(http.MethodPost, "/v1/reply", strings.NewReader(`{"unknown":true}`))
	invalidRequest.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(invalid, invalidRequest)
	if invalid.Code != http.StatusBadRequest {
		t.Fatalf("invalid: %d", invalid.Code)
	}
	legacy := httptest.NewRecorder()
	legacyRequest := httptest.NewRequest(http.MethodPost, "/v1/reply", strings.NewReader(`{"protocol":"inference/v1","identity":{"RunID":"run","ItemID":"item","DialogueID":"dialogue","Turn":1},"simulator_message":"hello","prior_pairs":null}`))
	legacyRequest.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(legacy, legacyRequest)
	if legacy.Code != http.StatusBadRequest {
		t.Fatalf("legacy: %d", legacy.Code)
	}
	tooLarge := httptest.NewRecorder()
	tooLargeRequest := httptest.NewRequest(http.MethodPost, "/v1/reply", bytes.NewReader(bytes.Repeat([]byte("x"), int(bodyLimit)+1)))
	tooLargeRequest.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(tooLarge, tooLargeRequest)
	if tooLarge.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized: %d", tooLarge.Code)
	}
}

func TestRunReturnsInjectedServeFailure(t *testing.T) {
	called := make(chan struct{})
	err := run(nil, nil, 1, func() error { close(called); return errors.New("bind failed") })
	if err == nil {
		t.Fatal("expected serve failure")
	}
	select {
	case <-called:
	default:
		t.Fatal("listen was not called")
	}
}
