package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	runapp "github.com/DaleCoopTP/orchestration-core/internal/application/run"
	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

const testAPIKey = "0123456789abcdef0123456789abcdef"

func TestAuthenticationAvoidsBackendForUnauthorizedRequests(t *testing.T) {
	tests := []struct {
		name   string
		values []string
		want   int
	}{
		{name: "missing", want: http.StatusUnauthorized},
		{name: "duplicate", values: []string{testAPIKey, testAPIKey}, want: http.StatusUnauthorized},
		{name: "wrong", values: []string{"incorrect-key"}, want: http.StatusUnauthorized},
		{name: "correct", values: []string{testAPIKey}, want: http.StatusAccepted},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			creator := &createSpy{result: runapp.CreateResult{RunID: testRunID}}
			api := newTestAPI(creator, &readerSpy{})
			request := httptest.NewRequest(http.MethodPost, "/v1/runs", strings.NewReader(validCreateJSON))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Idempotency-Key", "request-key-1")
			for _, value := range test.values {
				request.Header.Add("X-API-Key", value)
			}
			response := httptest.NewRecorder()
			api.ServeHTTP(response, request)
			if response.Code != test.want {
				t.Fatalf("status = %d, want %d", response.Code, test.want)
			}
			if test.want == http.StatusUnauthorized && creator.calls != 0 {
				t.Fatalf("unauthorized request called creator %d times", creator.calls)
			}
		})
	}
}

func TestCreateHandlerFirstReplayAndConflict(t *testing.T) {
	tests := []struct {
		name       string
		result     runapp.CreateResult
		err        error
		wantStatus int
		replayed   string
	}{
		{name: "first", result: runapp.CreateResult{RunID: testRunID}, wantStatus: http.StatusAccepted},
		{name: "replay", result: runapp.CreateResult{RunID: testRunID, Replayed: true}, wantStatus: http.StatusOK, replayed: "true"},
		{name: "overloaded", err: runapp.ErrOverloaded, wantStatus: http.StatusTooManyRequests},
		{name: "conflict", err: runapp.ErrIdempotencyConflict, wantStatus: http.StatusConflict},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			creator := &createSpy{result: test.result, err: test.err}
			response := serve(t, newTestAPI(creator, &readerSpy{}), http.MethodPost, "/v1/runs", validCreateJSON, map[string][]string{
				"Content-Type": {"application/json"}, "Idempotency-Key": {"request-key-1"},
			})
			if wantRetry := response.Code == http.StatusTooManyRequests; wantRetry != (response.Header().Get("Retry-After") != "") {
				t.Fatalf("Retry-After = %q with status %d", response.Header().Get("Retry-After"), response.Code)
			}
			if response.Code != test.wantStatus || response.Header().Get("Idempotency-Replayed") != test.replayed {
				t.Fatalf("status/replay = %d/%q", response.Code, response.Header().Get("Idempotency-Replayed"))
			}
			if test.err == nil && response.Header().Get("Location") != "/v1/runs/"+testRunID.String() {
				t.Fatalf("Location = %q", response.Header().Get("Location"))
			}
		})
	}
	t.Run("supplied seed", func(t *testing.T) {
		creator := &createSpy{result: runapp.CreateResult{RunID: testRunID}}
		body := `{"profile":{"key":"synthetic-echo","version":"1"},"sample_count":1,"seed":"` + strings.Repeat("A", 43) + `"}`
		response := serve(t, newTestAPI(creator, &readerSpy{}), http.MethodPost, "/v1/runs", body, map[string][]string{
			"Content-Type": {"application/json"}, "Idempotency-Key": {"request-key-1"},
		})
		if response.Code != http.StatusAccepted || !creator.command.Seed.Supplied() {
			t.Fatalf("seed create status/supplied = %d/%t", response.Code, creator.command.Seed.Supplied())
		}
	})
}

func TestCreateRequestRejections(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		headers    map[string][]string
		wantStatus int
		wantCode   string
	}{
		{name: "wrong media type", body: validCreateJSON, headers: map[string][]string{"Content-Type": {"text/plain"}, "Idempotency-Key": {"request-key-1"}}, wantStatus: http.StatusUnsupportedMediaType, wantCode: "unsupported_media_type"},
		{name: "oversized", body: strings.Repeat("x", maxCreateBodyBytes+1), headers: map[string][]string{"Content-Type": {"application/json"}, "Idempotency-Key": {"request-key-1"}}, wantStatus: http.StatusRequestEntityTooLarge, wantCode: "payload_too_large"},
		{name: "unknown field", body: `{"profile":{"key":"synthetic-echo","version":"1"},"sample_count":1,"extra":true}`, headers: map[string][]string{"Content-Type": {"application/json"}, "Idempotency-Key": {"request-key-1"}}, wantStatus: http.StatusBadRequest, wantCode: "invalid_request"},
		{name: "trailing value", body: validCreateJSON + ` {}`, headers: map[string][]string{"Content-Type": {"application/json"}, "Idempotency-Key": {"request-key-1"}}, wantStatus: http.StatusBadRequest, wantCode: "invalid_request"},
		{name: "invalid seed", body: `{"profile":{"key":"synthetic-echo","version":"1"},"sample_count":1,"seed":"not-base64"}`, headers: map[string][]string{"Content-Type": {"application/json"}, "Idempotency-Key": {"request-key-1"}}, wantStatus: http.StatusBadRequest, wantCode: "invalid_request"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			creator := &createSpy{}
			response := serve(t, newTestAPI(creator, &readerSpy{}), http.MethodPost, "/v1/runs", test.body, test.headers)
			if response.Code != test.wantStatus || errorCode(t, response) != test.wantCode || creator.calls != 0 {
				t.Fatalf("status/code/calls = %d/%q/%d", response.Code, errorCode(t, response), creator.calls)
			}
		})
	}
}

func TestStatusHandler(t *testing.T) {
	status := runapp.Status{RunID: testRunID, Status: domain.RunRunning, Profile: runapp.Profile{Key: "synthetic-echo", Version: "1"}, SampleCount: 1, CreatedAt: time.Date(2026, 8, 11, 0, 0, 0, 0, time.UTC), StartedAt: time.Date(2026, 8, 11, 0, 0, 0, 0, time.UTC), Failure: &runapp.Failure{Stage: domain.FailureStageDialogue, Code: "synthetic_failure"}}
	reader := &readerSpy{status: status}
	response := serve(t, newTestAPI(&createSpy{}, reader), http.MethodGet, "/v1/runs/"+testRunID.String(), "", nil)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"profile":{"key":"synthetic-echo","version":"1"}`) || !strings.Contains(response.Body.String(), `"dialogue_task_counts":{"pending":0`) || !strings.Contains(response.Body.String(), `"failure":{"stage":"dialogue","code":"synthetic_failure"}`) {
		t.Fatalf("status response = %d %s", response.Code, response.Body.String())
	}
	reader.statusErr = runapp.ErrRunNotFound
	response = serve(t, newTestAPI(&createSpy{}, reader), http.MethodGet, "/v1/runs/"+testRunID.String(), "", nil)
	if response.Code != http.StatusNotFound || errorCode(t, response) != "run_not_found" {
		t.Fatalf("not found response = %d %s", response.Code, response.Body.String())
	}
	response = serve(t, newTestAPI(&createSpy{}, reader), http.MethodGet, "/v1/runs/not-a-uuid", "", nil)
	if response.Code != http.StatusBadRequest || errorCode(t, response) != "invalid_request" {
		t.Fatalf("invalid ID response = %d %s", response.Code, response.Body.String())
	}
}

func TestResultHandler(t *testing.T) {
	tests := []struct {
		name       string
		result     json.RawMessage
		err        error
		wantStatus int
		wantCode   string
	}{
		{name: "ready", result: json.RawMessage(`{"version":"1","outcome":"completed"}`), wantStatus: http.StatusOK},
		{name: "not ready", err: runapp.ErrResultNotReady, wantStatus: http.StatusConflict, wantCode: "result_not_ready"},
		{name: "not found", err: runapp.ErrRunNotFound, wantStatus: http.StatusNotFound, wantCode: "run_not_found"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			response := serve(t, newTestAPI(&createSpy{}, &readerSpy{result: test.result, resultErr: test.err}), http.MethodGet, "/v1/runs/"+testRunID.String()+"/result", "", nil)
			if response.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d", response.Code, test.wantStatus)
			}
			if test.wantCode != "" && errorCode(t, response) != test.wantCode {
				t.Fatalf("error code = %q", errorCode(t, response))
			}
		})
	}
}

func TestPublicResponseSafety(t *testing.T) {
	response := serve(t, newTestAPI(&createSpy{}, &readerSpy{statusErr: errors.New("database password leaked")}), http.MethodGet, "/v1/runs/"+testRunID.String(), "", nil)
	if response.Code != http.StatusInternalServerError || response.Header().Get("X-Request-ID") == "" || response.Header().Get("Cache-Control") != "no-store" || !strings.HasPrefix(response.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("unsafe response headers/status: %d %#v", response.Code, response.Header())
	}
	if errorCode(t, response) != "internal_error" || strings.Contains(response.Body.String(), "password") {
		t.Fatalf("unsafe response body: %s", response.Body.String())
	}
	response = serve(t, newTestAPI(&createSpy{}, &readerSpy{}), http.MethodGet, "/", "", nil)
	if response.Code != http.StatusNotFound || response.Header().Get("X-Request-ID") == "" || response.Header().Get("Cache-Control") != "no-store" || !strings.HasPrefix(response.Header().Get("Content-Type"), "application/json") || errorCode(t, response) != "invalid_request" {
		t.Fatalf("unmatched public response is unsafe: %d %#v %s", response.Code, response.Header(), response.Body.String())
	}
}

func TestAdminEndpoints(t *testing.T) {
	for _, test := range []struct {
		path       string
		ready      bool
		wantStatus int
	}{
		{path: "/healthz", wantStatus: http.StatusOK},
		{path: "/readyz", ready: true, wantStatus: http.StatusOK},
		{path: "/readyz", ready: false, wantStatus: http.StatusServiceUnavailable},
	} {
		response := httptest.NewRecorder()
		Admin(func(context.Context) bool { return test.ready }).ServeHTTP(response, httptest.NewRequest(http.MethodGet, test.path, nil))
		if response.Code != test.wantStatus {
			t.Fatalf("%s ready=%t status = %d", test.path, test.ready, response.Code)
		}
	}
}

func TestAdminMetricsUseOnlyInjectedRegistry(t *testing.T) {
	registry := prometheus.NewRegistry()
	counter := prometheus.NewCounter(prometheus.CounterOpts{Name: "injected_only_total", Help: "Test metric."})
	registry.MustRegister(counter)
	counter.Inc()
	calls := 0
	response := httptest.NewRecorder()
	AdminWithMetrics(func(context.Context) bool { calls++; return true }, registry).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if response.Code != http.StatusOK || calls != 1 || !strings.Contains(response.Body.String(), "injected_only_total") || strings.Contains(response.Body.String(), "go_goroutines") {
		t.Fatalf("metrics response = %d %s", response.Code, response.Body.String())
	}
}

var testRunID = uuid.MustParse("018f0000-0000-7000-8000-000000000001")

const validCreateJSON = `{"profile":{"key":"synthetic-echo","version":"1"},"sample_count":1}`

type createSpy struct {
	calls   int
	command runapp.CreateCommand
	result  runapp.CreateResult
	err     error
}

func (s *createSpy) Create(_ context.Context, command runapp.CreateCommand) (runapp.CreateResult, error) {
	s.calls++
	s.command = command
	return s.result, s.err
}

type readerSpy struct {
	status    runapp.Status
	statusErr error
	result    json.RawMessage
	resultErr error
}

func (s *readerSpy) ReadStatus(context.Context, uuid.UUID) (runapp.Status, error) {
	return s.status, s.statusErr
}
func (s *readerSpy) ReadResult(context.Context, uuid.UUID) (json.RawMessage, error) {
	return s.result, s.resultErr
}

type requestIDs struct{ next int }

func (s *requestIDs) NewRequestID() string {
	s.next++
	return fmt.Sprintf("request-%d", s.next)
}

func newTestAPI(creator CreateService, reader runapp.Reader) *API {
	return New(testAPIKey, creator, reader, &requestIDs{})
}

func serve(t *testing.T, handler http.Handler, method, path, body string, headers map[string][]string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	request.Header.Set("X-API-Key", testAPIKey)
	for key, values := range headers {
		request.Header.Del(key)
		for _, value := range values {
			request.Header.Add(key, value)
		}
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func errorCode(t *testing.T, response *httptest.ResponseRecorder) string {
	t.Helper()
	var body struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	return body.Error.Code
}
