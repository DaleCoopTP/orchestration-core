package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/inference"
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

func TestHandlerServesSimulatorReplies(t *testing.T) {
	body, err := json.Marshal(inference.SimulatorRequest{
		Protocol:        inference.ProtocolV1,
		Identity:        inference.Identity{RunID: "run", ItemID: "item", DialogueID: "dialogue", Turn: 1},
		Scenario:        "scenario",
		SimulatorConfig: "config",
		ItemSeed:        inference.NewItemSeed(make([]byte, 32)),
	})
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/simulate", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"dialogue_id":"dialogue"`) {
		t.Fatalf("simulate: %d %s", recorder.Code, recorder.Body.String())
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

func TestSyntheticScenariosAreOptInAndIdentityKeyed(t *testing.T) {
	request := func(h http.Handler, target, body string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(recorder, r)
		return recorder
	}
	if got := request(handler(), "/v1/test/client?scenario=pass", validRequest); got.Code != http.StatusNotFound {
		t.Fatalf("default test endpoint status = %d", got.Code)
	}
	h := newHandler(options{syntheticTestMode: true})
	first := request(h, "/v1/test/client?scenario=retry_once", validRequest)
	if first.Code != http.StatusServiceUnavailable {
		t.Fatalf("first retry status = %d", first.Code)
	}
	secondBody := strings.Replace(validRequest, `"dialogue_id":"dialogue"`, `"dialogue_id":"new-dialogue"`, 1)
	second := request(h, "/v1/test/client?scenario=retry_once", secondBody)
	if second.Code != http.StatusOK || !strings.Contains(second.Body.String(), `"dialogue_id":"new-dialogue"`) {
		t.Fatalf("second retry response = %d %s", second.Code, second.Body.String())
	}
}

func TestSyntheticJudgeFailAndInvalidPreserveIdentity(t *testing.T) {
	const judgeRequest = `{"protocol":"inference/v1","identity":{"run_id":"run","item_id":"item","dialogue_id":"dialogue","turn":0},"criterion":"criterion","response_protocol":"protocol","scoring_protocol":"scoring","transcript":[]}`
	h := newHandler(options{syntheticTestMode: true})
	for _, test := range []struct {
		scenario string
		want     string
	}{{"fail", `"code":"fail","score":0`}, {"invalid", `"code":"pass","score":0`}} {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/v1/test/judge?scenario="+test.scenario, strings.NewReader(judgeRequest))
		request.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), test.want) || !strings.Contains(recorder.Body.String(), `"run_id":"run"`) {
			t.Fatalf("%s response = %d %s", test.scenario, recorder.Code, recorder.Body.String())
		}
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

func TestLatencyDelaysRepliesAndStopsWithTheRequest(t *testing.T) {
	h := newHandler(options{latencyMin: 30 * time.Millisecond, latencyMax: 40 * time.Millisecond})
	request := httptest.NewRequest(http.MethodPost, "/v1/reply", strings.NewReader(validRequest))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	startedAt := time.Now()
	h.ServeHTTP(recorder, request)
	if elapsed := time.Since(startedAt); recorder.Code != http.StatusOK || elapsed < 30*time.Millisecond {
		t.Fatalf("status %d after %v", recorder.Code, elapsed)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if (options{latencyMin: time.Hour, latencyMax: time.Hour}).pause(ctx) {
		t.Fatal("pause outlived a cancelled request")
	}
	if (options{latencyMin: 2, latencyMax: 1}).valid() {
		t.Fatal("inverted latency range was accepted")
	}
}

func TestRateLimitRejectsWithRetryAfter(t *testing.T) {
	limit := &quota{limit: 2}
	now := time.Unix(1_000, 0)
	for call, want := range []bool{true, true, false} {
		if got := limit.allow(now); got != want {
			t.Fatalf("call %d allowed = %t, want %t", call+1, got, want)
		}
	}
	if !limit.allow(now.Add(time.Second)) {
		t.Fatal("quota did not reset in the next second")
	}
	h := (&quota{limit: 1, window: time.Now().Add(time.Hour).Unix()}).wrap(func(http.ResponseWriter, *http.Request) {})
	for range 3 {
		recorder := httptest.NewRecorder()
		h(recorder, httptest.NewRequest(http.MethodPost, "/v1/reply", nil))
		if recorder.Code == http.StatusTooManyRequests {
			if recorder.Header().Get("Retry-After") == "" {
				t.Fatal("429 without Retry-After")
			}
			return
		}
	}
	t.Fatal("no call was rejected")
}
