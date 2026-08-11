package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	appdialogue "github.com/DaleCoopTP/orchestration-core/internal/application/dialogue"
	appfinal "github.com/DaleCoopTP/orchestration-core/internal/application/finalization"
	appjudge "github.com/DaleCoopTP/orchestration-core/internal/application/judge"
	"github.com/DaleCoopTP/orchestration-core/internal/config"
	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/deterministic"
	inferhttp "github.com/DaleCoopTP/orchestration-core/internal/inference/http"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/replay"
	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
	"github.com/DaleCoopTP/orchestration-core/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Getenv); err != nil {
		slog.Error("worker process stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, lookup func(string) string) error {
	roleValue, err := parseRole(args)
	if err != nil {
		return config.ErrInvalidWorkerConfiguration
	}
	processConfig, err := config.WorkerFromEnvironment(lookup, roleValue)
	if err != nil {
		return err
	}
	pool, err := pgstore.Open(ctx, processConfig.DatabaseURL)
	if err != nil {
		return errors.New("database connection is unavailable")
	}
	defer pool.Close()
	if err := pgstore.Ping(ctx, pool); err != nil {
		return errors.New("database connection is unavailable")
	}
	ready, err := pgstore.Ready(ctx, pool)
	if err != nil || !ready {
		return errors.New("database schema is not ready")
	}
	components, err := compose(processConfig, pool)
	if err != nil {
		return err
	}
	return worker.RunRole(ctx, processConfig.Role, components)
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

func compose(processConfig config.Worker, pool *pgxpool.Pool) (worker.Components, error) {
	policy := recovery.DefaultPolicy()
	queueStore := pgstore.NewTaskQueue(pool)
	recoveryStore, err := pgstore.NewTaskRecovery(pool, policy, recovery.NoJitter{})
	if err != nil {
		return worker.Components{}, errors.New("recovery configuration is invalid")
	}
	components := worker.Components{}
	if processConfig.Role == worker.RoleDialogue || processConfig.Role == worker.RoleAll {
		simulator, err := loadAdapters(processConfig.Simulator)
		if err != nil {
			return worker.Components{}, err
		}
		client, err := loadAdapters(processConfig.Client)
		if err != nil {
			return worker.Components{}, err
		}
		store := pgstore.NewDialogueStore(pool)
		handler := appdialogue.NewService(
			store, store, appdialogue.StaticSimulatorResolver{Mode: processConfig.Simulator.Mode, Simulator: simulator},
			client, appdialogue.UUIDv7Source{}, appdialogue.SystemClock{},
		)
		components.Dialogue, err = newRunner(queue.Dialogue, processConfig, policy, queueStore, recoveryStore, handler)
		if err != nil {
			return worker.Components{}, err
		}
	}
	if processConfig.Role == worker.RoleJudge || processConfig.Role == worker.RoleAll {
		adapter, err := loadAdapters(processConfig.Judge)
		if err != nil {
			return worker.Components{}, err
		}
		store := pgstore.NewJudgeStore(pool)
		handler := appjudge.NewService(store, store, adapter, appjudge.UUIDv7Source{}, appjudge.SystemClock{})
		components.Judge, err = newRunner(queue.Judge, processConfig, policy, queueStore, recoveryStore, handler)
		if err != nil {
			return worker.Components{}, err
		}
	}
	if processConfig.Role == worker.RoleMaintenance || processConfig.Role == worker.RoleAll {
		reaper, supervisorErr := recovery.NewSupervisor(policy, recovery.SystemTickerFactory{}, recoveryStore)
		if supervisorErr != nil {
			return worker.Components{}, errors.New("maintenance configuration is invalid")
		}
		finalizationPolicy := appfinal.DefaultPolicy()
		finalizationStore := pgstore.NewFinalizationStore(pool)
		finalizer, supervisorErr := appfinal.NewService(finalizationStore, finalizationPolicy)
		if supervisorErr != nil {
			return worker.Components{}, errors.New("maintenance configuration is invalid")
		}
		scanner, supervisorErr := appfinal.NewScanner(finalizationStore, finalizer, finalizationPolicy, processConfig.WorkerID, appfinal.SystemTickerFactory{}, 8)
		if supervisorErr != nil {
			return worker.Components{}, errors.New("maintenance configuration is invalid")
		}
		components.Maintenance, err = worker.Composite(reaper, scanner)
		if err != nil {
			return worker.Components{}, errors.New("maintenance configuration is invalid")
		}
	}
	return components, nil
}

func newRunner(kind queue.Kind, processConfig config.Worker, policy recovery.Policy, queueStore *pgstore.TaskQueue, recoveryStore *pgstore.TaskRecovery, handler worker.Handler) (*worker.Runner, error) {
	return worker.NewRunner(
		kind, processConfig.WorkerID, policy, recovery.NoJitter{}, worker.SystemClock{},
		worker.SystemTickerFactory{}, worker.SystemTimerFactory{}, queueStore, recoveryStore, handler,
		processConfig.PollInterval, processConfig.DrainTimeout,
	)
}

type inferenceAdapters interface {
	inference.Simulator
	inference.ClientBot
	inference.Judge
}

func loadAdapters(adapterConfig config.InferenceAdapter) (inferenceAdapters, error) {
	switch adapterConfig.Mode {
	case "deterministic":
		return deterministic.Adapters{}, nil
	case "http":
		adapter, err := inferhttp.New(inferhttp.Config{Endpoint: adapterConfig.Endpoint, Credential: adapterConfig.Credential})
		if err != nil {
			return nil, errors.New("inference adapter configuration is invalid")
		}
		return adapter, nil
	case "replay":
		file, err := os.Open(adapterConfig.ReplayFile)
		if err != nil {
			return nil, errors.New("inference replay is unavailable")
		}
		defer file.Close()
		adapter, err := replay.Load(file)
		if err != nil {
			return nil, errors.New("inference replay is invalid")
		}
		return adapter, nil
	default:
		return nil, errors.New("inference adapter mode is unsupported")
	}
}
