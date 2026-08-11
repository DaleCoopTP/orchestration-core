package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
)

var (
	errCommandRequired = errors.New("migration command is required")
	errUnknownCommand  = errors.New("unknown migration command")
	errSchemaNotReady  = errors.New("schema is not ready")
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:], os.Getenv("DATABASE_URL"), os.Stdout); err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("process stopped", "process", "migrate", "outcome", "failed", "safe_code", "operational_error")
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, databaseURL string, stdout io.Writer) error {
	if len(args) == 0 {
		return errCommandRequired
	}
	if len(args) != 1 {
		return errUnknownCommand
	}

	command := args[0]
	if command != "up" && command != "down" && command != "version" && command != "ready" {
		return errUnknownCommand
	}
	if databaseURL == "" {
		return pgstore.ErrDatabaseURLRequired
	}

	switch command {
	case "up":
		return pgstore.Up(ctx, databaseURL)
	case "down":
		return pgstore.Down(ctx, databaseURL)
	}

	pool, err := pgstore.Open(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := pgstore.Ping(ctx, pool); err != nil {
		return err
	}

	if command == "version" {
		version, err := pgstore.CurrentVersion(ctx, pool)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(stdout, version)
		return err
	}

	ready, err := pgstore.Ready(ctx, pool)
	if err != nil {
		return err
	}
	if !ready {
		return errSchemaNotReady
	}
	_, err = fmt.Fprintln(stdout, "ready")
	return err
}
