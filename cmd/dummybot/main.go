// dummybot is a synthetic deterministic client-bot endpoint for local demos.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/deterministic"
)

const bodyLimit int64 = 64 << 10

func handler() http.Handler {
	return newHandler(false)
}

func newHandler(syntheticTestMode bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/reply", synthetic(deterministic.Adapters{}.Reply))
	mux.HandleFunc("/v1/simulate", synthetic(deterministic.Adapters{}.Simulate))
	if syntheticTestMode {
		provider := &syntheticProvider{attempts: make(map[string]int)}
		mux.HandleFunc("/v1/test/client", provider.client)
		mux.HandleFunc("/v1/test/judge", provider.judge)
	}
	return mux
}

func synthetic[Request, Response any](respond func(context.Context, Request) (Response, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request Request
		if !decodeSynthetic(w, r, &request) {
			return
		}
		response, err := respond(r.Context(), request)
		if err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		writeSynthetic(w, response)
	}
}

type syntheticProvider struct {
	mu       sync.Mutex
	attempts map[string]int
}

func (p *syntheticProvider) next(kind, scenario string, identity inference.Identity) int {
	key := kind + "\x00" + scenario + "\x00" + identity.RunID + "\x00" + identity.ItemID
	p.mu.Lock()
	defer p.mu.Unlock()
	p.attempts[key]++
	return p.attempts[key]
}

func syntheticScenario(r *http.Request) (string, bool) {
	scenario := r.URL.Query().Get("scenario")
	switch scenario {
	case "pass", "fail", "retry_once", "always_retryable", "invalid", "block_until_cancelled":
		return scenario, true
	default:
		return "", false
	}
}

func decodeSynthetic[T any](w http.ResponseWriter, r *http.Request, out *T) bool {
	if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return false
	}
	defer r.Body.Close()
	// Read the whole body first so that an oversized request is reported as such
	// even when its leading bytes are already invalid JSON.
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, bodyLimit))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
			return false
		}
		http.Error(w, "invalid request", http.StatusBadRequest)
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil || decoder.Decode(&struct{}{}) != io.EOF {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return false
	}
	return true
}

func (p *syntheticProvider) client(w http.ResponseWriter, r *http.Request) {
	scenario, ok := syntheticScenario(r)
	if !ok {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	var request inference.ClientRequest
	if !decodeSynthetic(w, r, &request) {
		return
	}
	if request.Validate() != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	attempt := p.next("client", scenario, request.Identity)
	if syntheticControl(w, r, scenario, attempt) {
		return
	}
	response, err := (deterministic.Adapters{}).Reply(r.Context(), request)
	if err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	writeSynthetic(w, response)
}

func (p *syntheticProvider) judge(w http.ResponseWriter, r *http.Request) {
	scenario, ok := syntheticScenario(r)
	if !ok {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	var request inference.JudgeRequest
	if !decodeSynthetic(w, r, &request) {
		return
	}
	if request.Validate() != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	attempt := p.next("judge", scenario, request.Identity)
	if syntheticControl(w, r, scenario, attempt) {
		return
	}
	verdict := inference.Verdict{Code: "pass", Score: 100}
	if scenario == "fail" {
		verdict = inference.Verdict{Code: "fail", Score: 0}
	}
	if scenario == "invalid" {
		verdict = inference.Verdict{Code: "pass", Score: 0}
	}
	writeSynthetic(w, inference.JudgeResponse{Protocol: request.Protocol, Identity: request.Identity, Verdict: verdict})
}

func syntheticControl(w http.ResponseWriter, r *http.Request, scenario string, attempt int) bool {
	if scenario == "always_retryable" || (scenario == "retry_once" && attempt == 1) {
		http.Error(w, "synthetic unavailable", http.StatusServiceUnavailable)
		return true
	}
	if scenario == "block_until_cancelled" && attempt == 1 {
		<-r.Context().Done()
		return true
	}
	return false
}

func writeSynthetic(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func main() {
	addr := flag.String("listen", ":8081", "listen address")
	shutdown := flag.Duration("shutdown-timeout", 5*time.Second, "shutdown timeout")
	syntheticTestMode := flag.Bool("synthetic-test-mode", false, "enable local synthetic test scenarios")
	flag.Parse()
	if *shutdown <= 0 {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("process stopped", "process", "dummybot", "outcome", "failed", "safe_code", "configuration_error")
		os.Exit(1)
	}
	server := &http.Server{Addr: *addr, Handler: newHandler(*syntheticTestMode), ReadHeaderTimeout: 5 * time.Second}
	done := make(chan os.Signal, 1)
	signal.Notify(done, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(done)
	if err := run(server, done, *shutdown, server.ListenAndServe); err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("process stopped", "process", "dummybot", "outcome", "failed", "safe_code", "operational_error")
		os.Exit(1)
	}
}

func run(server *http.Server, done <-chan os.Signal, shutdown time.Duration, listen func() error) error {
	if shutdown <= 0 {
		return errors.New("invalid shutdown timeout")
	}
	serveResult := make(chan error, 1)
	go func() { serveResult <- listen() }()
	select {
	case err := <-serveResult:
		if err == nil || errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return errors.New("serve failure")
	case <-done:
	}
	ctx, cancel := context.WithTimeout(context.Background(), shutdown)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		return errors.New("shutdown failure")
	}
	return nil
}
