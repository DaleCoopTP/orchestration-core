package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	runapp "github.com/DaleCoopTP/orchestration-core/internal/application/run"
	"github.com/DaleCoopTP/orchestration-core/internal/config"
	"github.com/DaleCoopTP/orchestration-core/internal/httpapi"
	"github.com/DaleCoopTP/orchestration-core/internal/observability"
	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/profiles"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

const shutdownTimeout = 10 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Getenv); err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("process stopped", "process", "api", "outcome", "failed", "safe_code", "operational_error")
		os.Exit(1)
	}
}

func run(ctx context.Context, lookup func(string) string) error {
	processConfig, err := config.APIFromEnvironment(lookup)
	if err != nil {
		return err
	}
	registry, err := profiles.NewRegistry(profiles.Builtin()...)
	if err != nil {
		return errors.New("profile registry is invalid")
	}
	pool, err := pgstore.Open(ctx, processConfig.DatabaseURL)
	if err != nil {
		return errors.New("database connection is unavailable")
	}
	defer pool.Close()
	if !ready(ctx, pool, registry) {
		return errors.New("database schema is not ready")
	}

	runStore := pgstore.NewRunCreator(pool)
	creator := runapp.NewService(registry, runStore, runapp.UUIDv7Source{}, runapp.RandomSeedSource{})
	creator.LimitBacklog(runStore, processConfig.MaxPendingTasks)
	api := httpapi.New(processConfig.APIKey, creator, pgstore.NewRunReader(pool), httpapi.UUIDRequestIDs{})
	metricRegistry := prometheus.NewRegistry()
	metrics, err := observability.NewMetrics(metricRegistry, "api")
	if err != nil {
		return errors.New("observability configuration is invalid")
	}
	logger := observability.NewLogger(slog.New(slog.NewJSONHandler(os.Stderr, nil)), "api", "api")
	var live atomic.Bool
	live.Store(true)
	defer live.Store(false)
	readiness := func(requestCtx context.Context) bool {
		isReady := live.Load() && ctx.Err() == nil && requestCtx.Err() == nil && ready(requestCtx, pool, registry)
		metrics.SetReady("api", isReady)
		return isReady
	}
	admin := observability.InstrumentHTTP(httpapi.AdminWithMetrics(readiness, metricRegistry), metrics, logger)
	publicServer := &http.Server{Addr: processConfig.PublicAddr, Handler: observability.InstrumentHTTP(api, metrics, logger), ReadHeaderTimeout: 5 * time.Second}
	adminServer := &http.Server{Addr: processConfig.AdminAddr, Handler: admin, ReadHeaderTimeout: 5 * time.Second}
	metrics.SetReady("api", true)
	defer metrics.SetReady("api", false)
	return serve(ctx, publicServer, adminServer)
}

func ready(ctx context.Context, pool *pgxpool.Pool, registry *profiles.Registry) bool {
	if registry == nil {
		return false
	}
	for _, profile := range profiles.Builtin() {
		if _, err := registry.Resolve(profile.Identity()); err != nil {
			return false
		}
	}
	if err := pgstore.Ping(ctx, pool); err != nil {
		return false
	}
	ready, err := pgstore.Ready(ctx, pool)
	return err == nil && ready
}

func serve(ctx context.Context, servers ...*http.Server) error {
	errorsCh := make(chan error, len(servers))
	for _, server := range servers {
		server := server
		go func() { errorsCh <- server.ListenAndServe() }()
	}
	received := 0
	var listenErr error
	select {
	case <-ctx.Done():
	case err := <-errorsCh:
		received++
		if !errors.Is(err, http.ErrServerClosed) {
			listenErr = err
		}
	}
	shutdownServers(servers)
	for received < len(servers) {
		<-errorsCh
		received++
	}
	if listenErr != nil {
		return fmt.Errorf("listen: %w", listenErr)
	}
	return nil
}

func shutdownServers(servers []*http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	var group sync.WaitGroup
	for _, server := range servers {
		group.Add(1)
		go func() {
			defer group.Done()
			_ = server.Shutdown(ctx)
		}()
	}
	group.Wait()
}
