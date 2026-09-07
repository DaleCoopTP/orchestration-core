package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/config"
	"github.com/DaleCoopTP/orchestration-core/internal/httpapi"
	"github.com/DaleCoopTP/orchestration-core/internal/observability"
	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

type workerTelemetry struct {
	registry *prometheus.Registry
	metrics  *observability.Metrics
	logger   observability.Logger
}

func newWorkerTelemetry(role worker.Role) (workerTelemetry, error) {
	registry := prometheus.NewRegistry()
	metrics, err := observability.NewMetrics(registry, string(role))
	if err != nil {
		return workerTelemetry{}, errors.New("observability configuration is invalid")
	}
	logger := observability.NewLogger(slog.New(slog.NewJSONHandler(os.Stderr, nil)), "worker", string(role))
	return workerTelemetry{registry: registry, metrics: metrics, logger: logger}, nil
}

type workerAdmin struct {
	server     *http.Server
	processCtx context.Context
	pool       *pgxpool.Pool
	metrics    *observability.Metrics
	role       string
	live       atomic.Bool
}

func newWorkerAdmin(ctx context.Context, cfg config.Worker, pool *pgxpool.Pool, telemetry workerTelemetry) *workerAdmin {
	admin := &workerAdmin{processCtx: ctx, pool: pool, metrics: telemetry.metrics, role: string(cfg.Role)}
	admin.live.Store(true)
	admin.metrics.SetReady(admin.role, true)
	handler := observability.InstrumentHTTP(httpapi.AdminWithMetrics(admin.ready, telemetry.registry), telemetry.metrics, telemetry.logger)
	admin.server = &http.Server{Addr: cfg.AdminAddr, Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	return admin
}

func (a *workerAdmin) stop() {
	a.live.Store(false)
	a.metrics.SetReady(a.role, false)
}

func (a *workerAdmin) ready(ctx context.Context) bool {
	ready := a.databaseReady(ctx)
	a.metrics.SetReady(a.role, ready)
	return ready
}

func (a *workerAdmin) databaseReady(ctx context.Context) bool {
	if !a.live.Load() || a.processCtx.Err() != nil || ctx.Err() != nil {
		return false
	}
	if err := pgstore.Ping(ctx, a.pool); err != nil {
		return false
	}
	ready, err := pgstore.Ready(ctx, a.pool)
	return err == nil && ready
}
