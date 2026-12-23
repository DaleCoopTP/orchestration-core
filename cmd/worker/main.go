package main

import (
	"context"
	"flag"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/DaleCoopTP/orchestration-core/internal/config"
	"github.com/DaleCoopTP/orchestration-core/internal/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Getenv); err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("process stopped", "process", "worker", "outcome", "failed", "safe_code", "operational_error")
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, lookup func(string) string) error {
	processConfig, err := loadWorkerConfig(args, lookup)
	if err != nil {
		return err
	}
	pool, err := openReadyDatabase(ctx, processConfig.DatabaseURL, processConfig.DatabaseMaxConns)
	if err != nil {
		return err
	}
	defer pool.Close()
	telemetry, err := newWorkerTelemetry(processConfig.Role)
	if err != nil {
		return err
	}
	components, err := compose(processConfig, pool, telemetry.metrics, telemetry.logger)
	if err != nil {
		return err
	}
	admin := newWorkerAdmin(ctx, processConfig, pool, telemetry)
	defer admin.stop()
	return serve(ctx, admin.server, func(runCtx context.Context) error {
		return worker.RunRole(runCtx, processConfig.Role, components)
	})
}

func loadWorkerConfig(args []string, lookup func(string) string) (config.Worker, error) {
	roleValue, err := parseRole(args)
	if err != nil {
		return config.Worker{}, config.ErrInvalidWorkerConfiguration
	}
	return config.WorkerFromEnvironment(lookup, roleValue)
}

func parseRole(args []string) (string, error) {
	flags := flag.NewFlagSet("worker", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	role := flags.String("role", "", "worker role")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
		return "", worker.ErrInvalidRole
	}
	if _, err := worker.ParseRole(*role); err != nil {
		return "", err
	}
	return *role, nil
}
