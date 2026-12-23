//go:build integration

package integration_test

import (
	"context"
	"testing"
	"time"

	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
	"github.com/DaleCoopTP/orchestration-core/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

func assertWorkerSurvivesConnectionLoss(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	t.Run("worker survives terminated database connections", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		workerPool, err := pgxpool.New(ctx, pool.Config().ConnString()+"&application_name=resilience_worker")
		if err != nil {
			t.Fatalf("open worker pool: %v", err)
		}
		defer workerPool.Close()
		policy := recovery.DefaultPolicy()
		recoverer, err := pgstore.NewTaskRecovery(workerPool, policy, recovery.NoJitter{})
		if err != nil {
			t.Fatalf("create recovery: %v", err)
		}
		handled := make(chan queue.Lease, 2)
		handler := worker.HandlerFunc(func(_ context.Context, lease queue.Lease) error { handled <- lease; return nil })
		runner, err := worker.NewRunner(
			queue.Dialogue, "resilience-worker", policy, recovery.NoJitter{}, worker.SystemClock{},
			worker.SystemTickerFactory{}, worker.SystemTimerFactory{}, pgstore.NewTaskQueue(workerPool), recoverer, handler,
			20*time.Millisecond, time.Second,
		)
		if err != nil {
			t.Fatalf("create runner: %v", err)
		}
		failures := make(chan string, 64)
		runner.SetFailureReporter(failureRecorder(failures))
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- runner.Run(runCtx) }()

		now := databaseTime(t, ctx, pool)
		insertQueueTask(t, ctx, pool, queue.Dialogue, now, now)
		awaitHandled(t, handled, done)
		deadline := time.Now().Add(10 * time.Second)
		for len(failures) == 0 {
			if time.Now().After(deadline) {
				t.Fatal("terminated connections never surfaced as a claim failure")
			}
			if _, err := pool.Exec(ctx, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'resilience_worker'"); err != nil {
				t.Fatalf("terminate worker connections: %v", err)
			}
			time.Sleep(20 * time.Millisecond)
		}
		if operation := <-failures; operation != "task_claim" {
			t.Fatalf("reported operation = %s", operation)
		}
		insertQueueTask(t, ctx, pool, queue.Dialogue, now, now)
		awaitHandled(t, handled, done)
		stop()
		if err := <-done; err != nil {
			t.Fatalf("runner stopped with %v", err)
		}
	})
}

func awaitHandled(t *testing.T, handled <-chan queue.Lease, done <-chan error) {
	t.Helper()
	select {
	case <-handled:
	case err := <-done:
		t.Fatalf("runner exited early: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("task was not handled")
	}
}

type failureRecorder chan string

func (r failureRecorder) ReportFailure(_ context.Context, operation string, _ error) { r <- operation }
