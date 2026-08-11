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
	"syscall"
	"time"

	runapp "github.com/DaleCoopTP/orchestration-core/internal/application/run"
	"github.com/DaleCoopTP/orchestration-core/internal/config"
	"github.com/DaleCoopTP/orchestration-core/internal/httpapi"
	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/profiles"
	"github.com/jackc/pgx/v5/pgxpool"
)

const shutdownTimeout = 10 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Getenv); err != nil {
		slog.Error("API process stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, lookup func(string) string) error {
	processConfig, err := config.APIFromEnvironment(lookup)
	if err != nil {
		return err
	}
	registry, err := profiles.NewRegistry(profiles.SyntheticEchoProfile())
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

	creator := runapp.NewService(registry, pgstore.NewRunCreator(pool), runapp.UUIDv7Source{}, runapp.RandomSeedSource{}, runapp.SystemClock{})
	api := httpapi.New(processConfig.APIKey, creator, pgstore.NewRunReader(pool), httpapi.UUIDRequestIDs{})
	admin := httpapi.Admin(func(requestCtx context.Context) bool { return ready(requestCtx, pool, registry) })
	publicServer := &http.Server{Addr: processConfig.PublicAddr, Handler: api, ReadHeaderTimeout: 5 * time.Second}
	adminServer := &http.Server{Addr: processConfig.AdminAddr, Handler: admin, ReadHeaderTimeout: 5 * time.Second}
	return serve(ctx, publicServer, adminServer)
}

func ready(ctx context.Context, pool *pgxpool.Pool, registry *profiles.Registry) bool {
	if registry == nil {
		return false
	}
	if _, err := registry.Resolve(profiles.SyntheticEchoProfile().Identity()); err != nil {
		return false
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
