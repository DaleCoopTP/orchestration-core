package main

import (
	"context"
	"errors"
	"net/http"
	"time"

	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
)

func openReadyDatabase(ctx context.Context, databaseURL string, maxConns int) (*pgxpool.Pool, error) {
	pool, err := pgstore.OpenPool(ctx, databaseURL, maxConns)
	if err != nil {
		return nil, errors.New("database connection is unavailable")
	}
	if err := pgstore.Ping(ctx, pool); err != nil {
		pool.Close()
		return nil, errors.New("database connection is unavailable")
	}
	ready, err := pgstore.Ready(ctx, pool)
	if err != nil || !ready {
		pool.Close()
		return nil, errors.New("database schema is not ready")
	}
	return pool, nil
}

func serve(ctx context.Context, server *http.Server, runSupervisor func(context.Context) error) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, 2)
	go func() { results <- server.ListenAndServe() }()
	go func() { results <- runSupervisor(runCtx) }()
	first := <-results
	cancel()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	_ = server.Shutdown(shutdownCtx)
	shutdownCancel()
	second := <-results
	if !errors.Is(first, http.ErrServerClosed) && first != nil {
		return errors.New("worker operational failure")
	}
	if !errors.Is(second, http.ErrServerClosed) && second != nil {
		return errors.New("worker operational failure")
	}
	return nil
}
