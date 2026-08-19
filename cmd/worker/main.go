package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	appdialogue "github.com/DaleCoopTP/orchestration-core/internal/application/dialogue"
	appfinal "github.com/DaleCoopTP/orchestration-core/internal/application/finalization"
	appjudge "github.com/DaleCoopTP/orchestration-core/internal/application/judge"
	"github.com/DaleCoopTP/orchestration-core/internal/config"
	"github.com/DaleCoopTP/orchestration-core/internal/httpapi"
	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/deterministic"
	inferhttp "github.com/DaleCoopTP/orchestration-core/internal/inference/http"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/replay"
	"github.com/DaleCoopTP/orchestration-core/internal/observability"
	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
	"github.com/DaleCoopTP/orchestration-core/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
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
	metricRegistry := prometheus.NewRegistry()
	metrics, err := observability.NewMetrics(metricRegistry, string(processConfig.Role))
	if err != nil {
		return errors.New("observability configuration is invalid")
	}
	logger := observability.NewLogger(slog.New(slog.NewJSONHandler(os.Stderr, nil)), "worker", string(processConfig.Role))
	components, err := compose(processConfig, pool, metrics, logger)
	if err != nil {
		return err
	}
	var live atomic.Bool
	live.Store(true)
	metrics.SetReady(string(processConfig.Role), true)
	defer metrics.SetReady(string(processConfig.Role), false)
	defer live.Store(false)
	readiness := func(requestCtx context.Context) bool {
		if !live.Load() || ctx.Err() != nil || requestCtx.Err() != nil {
			metrics.SetReady(string(processConfig.Role), false)
			return false
		}
		if err := pgstore.Ping(requestCtx, pool); err != nil {
			metrics.SetReady(string(processConfig.Role), false)
			return false
		}
		ready, readyErr := pgstore.Ready(requestCtx, pool)
		isReady := readyErr == nil && ready
		metrics.SetReady(string(processConfig.Role), isReady)
		return isReady
	}
	admin := observability.InstrumentHTTP(httpapi.AdminWithMetrics(readiness, metricRegistry), metrics, logger)
	return serve(ctx, &http.Server{Addr: processConfig.AdminAddr, Handler: admin, ReadHeaderTimeout: 5 * time.Second}, func(runCtx context.Context) error {
		return worker.RunRole(runCtx, processConfig.Role, components)
	})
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

func compose(processConfig config.Worker, pool *pgxpool.Pool, metrics *observability.Metrics, logger observability.Logger) (worker.Components, error) {
	policy := recovery.DefaultPolicy()
	finalizationPolicy := appfinal.DefaultPolicy()
	if processConfig.LocalTestPolicy == "e2e-fast-v1" {
		policy = e2eRecoveryPolicy()
		finalizationPolicy = e2eFinalizationPolicy()
	}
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
		components.Dialogue, err = newRunner(queue.Dialogue, processConfig, policy, queueStore, recoveryStore, handler, metrics)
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
		components.Judge, err = newRunner(queue.Judge, processConfig, policy, queueStore, recoveryStore, handler, metrics)
		if err != nil {
			return worker.Components{}, err
		}
	}
	if processConfig.Role == worker.RoleMaintenance || processConfig.Role == worker.RoleAll {
		reaper, supervisorErr := recovery.NewSupervisor(policy, recovery.SystemTickerFactory{}, recoveryStore)
		if supervisorErr != nil {
			return worker.Components{}, errors.New("maintenance configuration is invalid")
		}
		finalizationStore := pgstore.NewFinalizationStore(pool)
		finalizer, supervisorErr := appfinal.NewService(finalizationStore, finalizationPolicy)
		if supervisorErr != nil {
			return worker.Components{}, errors.New("maintenance configuration is invalid")
		}
		scanner, supervisorErr := appfinal.NewScanner(finalizationStore, finalizer, finalizationPolicy, processConfig.WorkerID, appfinal.SystemTickerFactory{}, 8)
		if supervisorErr != nil {
			return worker.Components{}, errors.New("maintenance configuration is invalid")
		}
		sampler, supervisorErr := observability.NewSampler(pgstore.NewSamplerStore(pool), metrics, logger, 15*time.Second, 5*time.Second, observability.SystemTickerFactory{})
		if supervisorErr != nil {
			return worker.Components{}, errors.New("maintenance configuration is invalid")
		}
		components.Maintenance, err = worker.Composite(reaper, scanner, sampler)
		if err != nil {
			return worker.Components{}, errors.New("maintenance configuration is invalid")
		}
	}
	return components, nil
}

func e2eRecoveryPolicy() recovery.Policy {
	policy := recovery.DefaultPolicy()
	policy.TaskLease = 4 * time.Second
	policy.HeartbeatInterval = 500 * time.Millisecond
	policy.HeartbeatJitter = 0
	policy.HeartbeatTimeout = 200 * time.Millisecond
	policy.SafetyMargin = 500 * time.Millisecond
	policy.ReaperInterval = 200 * time.Millisecond
	policy.ReclaimGrace = 0
	policy.DialogueRetryBase = 100 * time.Millisecond
	policy.JudgeRetryBase = 100 * time.Millisecond
	policy.RetryCap = 400 * time.Millisecond
	return policy
}

func e2eFinalizationPolicy() appfinal.Policy {
	policy := appfinal.DefaultPolicy()
	policy.OperationDeadline = 2 * time.Second
	policy.LeaseDuration = 5 * time.Second
	policy.ScannerInterval = 100 * time.Millisecond
	policy.RetryBase = 100 * time.Millisecond
	policy.RetryCap = 400 * time.Millisecond
	return policy
}

func newRunner(kind queue.Kind, processConfig config.Worker, policy recovery.Policy, queueStore *pgstore.TaskQueue, recoveryStore *pgstore.TaskRecovery, handler worker.Handler, metrics *observability.Metrics) (*worker.Runner, error) {
	runner, err := worker.NewRunner(
		kind, processConfig.WorkerID, policy, recovery.NoJitter{}, worker.SystemClock{},
		worker.SystemTickerFactory{}, worker.SystemTimerFactory{}, queueStore, recoveryStore, handler,
		processConfig.PollInterval, processConfig.DrainTimeout,
	)
	if err == nil {
		runner.SetObserver(metrics)
	}
	return runner, err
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
