package main

import (
	"context"
	"errors"
	"time"

	appdialogue "github.com/DaleCoopTP/orchestration-core/internal/application/dialogue"
	appfinal "github.com/DaleCoopTP/orchestration-core/internal/application/finalization"
	appjudge "github.com/DaleCoopTP/orchestration-core/internal/application/judge"
	"github.com/DaleCoopTP/orchestration-core/internal/config"
	"github.com/DaleCoopTP/orchestration-core/internal/observability"
	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
	"github.com/DaleCoopTP/orchestration-core/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

// finalizationBatch bounds one scanner tick; anything left waits for the next.
const finalizationBatch = 256

func compose(processConfig config.Worker, pool *pgxpool.Pool, metrics *observability.Metrics, logger observability.Logger) (worker.Components, error) {
	policy := recovery.DefaultPolicy()
	finalizationPolicy := appfinal.DefaultPolicy()
	if processConfig.LocalTestPolicy == "e2e-fast-v1" {
		policy = e2eRecoveryPolicy()
		finalizationPolicy = e2eFinalizationPolicy()
	}
	policy.PoolSize = processConfig.Concurrency
	queueStore := pgstore.NewTaskQueue(pool)
	recoveryStore, err := pgstore.NewTaskRecovery(pool, policy, recovery.UniformJitter{})
	if err != nil {
		return worker.Components{}, errors.New("recovery configuration is invalid")
	}
	finalizationStore := pgstore.NewFinalizationStore(pool)
	finalizer, err := appfinal.NewService(finalizationStore, finalizationPolicy)
	if err != nil {
		return worker.Components{}, errors.New("finalization configuration is invalid")
	}
	components := worker.Components{}
	if processConfig.Role == worker.RoleDialogue || processConfig.Role == worker.RoleAll {
		components.Dialogue, err = composeDialogue(processConfig, pool, policy, finalizer, queueStore, recoveryStore, metrics, logger)
		if err != nil {
			return worker.Components{}, err
		}
	}
	if processConfig.Role == worker.RoleJudge || processConfig.Role == worker.RoleAll {
		components.Judge, err = composeJudge(processConfig, pool, policy, finalizer, queueStore, recoveryStore, metrics, logger)
		if err != nil {
			return worker.Components{}, err
		}
	}
	if processConfig.Role == worker.RoleMaintenance || processConfig.Role == worker.RoleAll {
		components.Maintenance, err = composeMaintenance(processConfig, pool, policy, finalizationPolicy, finalizationStore, finalizer, recoveryStore, metrics, logger)
		if err != nil {
			return worker.Components{}, err
		}
	}
	return components, nil
}

func composeDialogue(processConfig config.Worker, pool *pgxpool.Pool, policy recovery.Policy, finalizer *appfinal.Service, queueStore *pgstore.TaskQueue, recoveryStore *pgstore.TaskRecovery, metrics *observability.Metrics, logger observability.Logger) (worker.Supervisor, error) {
	loader := adapterLoader{config: processConfig, limits: pgstore.NewRateLimitStore(pool), metrics: metrics}
	simulator, err := loader.load("simulator", processConfig.Simulator)
	if err != nil {
		return nil, err
	}
	client, err := loader.load("client", processConfig.Client)
	if err != nil {
		return nil, err
	}
	store := pgstore.NewDialogueStore(pool)
	handler := appdialogue.NewService(
		store, store, appdialogue.StaticSimulatorResolver{Mode: processConfig.Simulator.Mode, Simulator: simulator},
		client, appdialogue.UUIDv7Source{},
	)
	return newRunner(queue.Dialogue, processConfig, policy, finalizer, queueStore, recoveryStore, handler, metrics, logger)
}

func composeJudge(processConfig config.Worker, pool *pgxpool.Pool, policy recovery.Policy, finalizer *appfinal.Service, queueStore *pgstore.TaskQueue, recoveryStore *pgstore.TaskRecovery, metrics *observability.Metrics, logger observability.Logger) (worker.Supervisor, error) {
	loader := adapterLoader{config: processConfig, limits: pgstore.NewRateLimitStore(pool), metrics: metrics}
	adapter, err := loader.load("judge", processConfig.Judge)
	if err != nil {
		return nil, err
	}
	store := pgstore.NewJudgeStore(pool)
	handler := appjudge.NewService(store, store, adapter, appjudge.UUIDv7Source{})
	return newRunner(queue.Judge, processConfig, policy, finalizer, queueStore, recoveryStore, handler, metrics, logger)
}

func composeMaintenance(processConfig config.Worker, pool *pgxpool.Pool, policy recovery.Policy, finalizationPolicy appfinal.Policy, finalizationStore *pgstore.FinalizationStore, finalizer *appfinal.Service, recoveryStore *pgstore.TaskRecovery, metrics *observability.Metrics, logger observability.Logger) (worker.Supervisor, error) {
	reaper, supervisorErr := recovery.NewSupervisor(policy, recovery.SystemTickerFactory{}, recoveryStore)
	if supervisorErr != nil {
		return nil, errors.New("maintenance configuration is invalid")
	}
	reaper.SetFailureReporter(logger)
	scanner, supervisorErr := appfinal.NewScanner(finalizationStore, finalizer, finalizationPolicy, processConfig.WorkerID, appfinal.SystemTickerFactory{}, finalizationBatch)
	if supervisorErr != nil {
		return nil, errors.New("maintenance configuration is invalid")
	}
	scanner.SetFailureReporter(logger)
	sampler, supervisorErr := observability.NewSampler(pgstore.NewSamplerStore(pool), metrics, logger, 15*time.Second, 5*time.Second, observability.SystemTickerFactory{})
	if supervisorErr != nil {
		return nil, errors.New("maintenance configuration is invalid")
	}
	maintenance, err := worker.Composite(reaper, scanner, sampler)
	if err != nil {
		return nil, errors.New("maintenance configuration is invalid")
	}
	return maintenance, nil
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

func newRunner(kind queue.Kind, processConfig config.Worker, policy recovery.Policy, finalizer *appfinal.Service, queueStore *pgstore.TaskQueue, recoveryStore *pgstore.TaskRecovery, handler worker.Handler, metrics *observability.Metrics, logger observability.Logger) (*worker.Runner, error) {
	runner, err := worker.NewRunner(
		kind, processConfig.WorkerID, policy, recovery.UniformJitter{}, worker.SystemClock{},
		worker.SystemTickerFactory{}, worker.SystemTimerFactory{}, queueStore, recoveryStore, handler,
		processConfig.PollInterval, processConfig.DrainTimeout,
	)
	if err == nil {
		runner.SetObserver(metrics)
		runner.SetFailureReporter(logger)
		if processConfig.FinalizeOnCompletion {
			runner.SetAfterFinal(func(ctx context.Context, lease queue.Lease) error {
				return finalizer.FinalizeIfFinished(ctx, lease.RunID, processConfig.WorkerID)
			})
		}
	}
	return runner, err
}
