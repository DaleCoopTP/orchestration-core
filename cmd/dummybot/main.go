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
	"syscall"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/deterministic"
)

const bodyLimit int64 = 64 << 10

func handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/reply", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		defer r.Body.Close()
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, bodyLimit))
		if err != nil {
			http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
			return
		}
		var q inference.ClientRequest
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&q); err != nil || dec.Decode(&struct{}{}) != io.EOF {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		out, err := (deterministic.Adapters{}).Reply(r.Context(), q)
		if err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	})
	return mux
}
func main() {
	addr := flag.String("listen", ":8081", "listen address")
	shutdown := flag.Duration("shutdown-timeout", 5*time.Second, "shutdown timeout")
	flag.Parse()
	if *shutdown <= 0 {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("process stopped", "process", "dummybot", "outcome", "failed", "safe_code", "configuration_error")
		os.Exit(1)
	}
	server := &http.Server{Addr: *addr, Handler: handler(), ReadHeaderTimeout: 5 * time.Second}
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
