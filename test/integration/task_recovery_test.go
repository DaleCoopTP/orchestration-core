//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func assertTaskRecovery(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	policy := recovery.DefaultPolicy()
	recoverer, err := pgstore.NewTaskRecovery(pool, policy, recovery.NoJitter{})
	if err != nil {
		t.Fatalf("create task recovery: %v", err)
	}
	queueStore := pgstore.NewTaskQueue(pool)
	now := databaseTime(t, ctx, pool)

	t.Run("current retryable failure schedules kind backoff", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		insertQueueTask(t, ctx, pool, queue.Dialogue, now, now)
		lease := mustClaim(t, ctx, queueStore, queue.Dialogue, "retry-worker")
		failure := handlerFailure(t, recovery.Retryable, domain.FailureStageDialogue, "temporarily_unavailable")
		before := databaseTime(t, ctx, pool)
		resolution, err := recoverer.ResolveFailure(ctx, recovery.FailureRequest{
			Lease: lease, Failure: failure, RetryAfter: policy.DialogueRetryBase,
		})
		if err != nil || resolution != recovery.ResolutionRequeued {
			t.Fatalf("retry resolution/error = %q/%v", resolution, err)
		}
		assertTaskState(t, ctx, pool, lease.TaskID, "pending", 1, 1, before.Add(policy.DialogueRetryBase), databaseTime(t, ctx, pool).Add(policy.DialogueRetryBase))
	})

	t.Run("exhausted retryable failure dead letters item", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		taskID := insertQueueTask(t, ctx, pool, queue.Dialogue, now, now)
		if _, err := pool.Exec(ctx, "UPDATE tasks SET attempts = 2, lease_token = 2 WHERE id = $1", taskID); err != nil {
			t.Fatalf("prepare exhausted task: %v", err)
		}
		lease := mustClaim(t, ctx, queueStore, queue.Dialogue, "exhaust-worker")
		failure := handlerFailure(t, recovery.Retryable, domain.FailureStageDialogue, "temporarily_unavailable")
		resolution, err := recoverer.ResolveFailure(ctx, recovery.FailureRequest{
			Lease: lease, Failure: failure, RetryAfter: policy.DialogueRetryBase,
		})
		if err != nil || resolution != recovery.ResolutionDeadLetter {
			t.Fatalf("exhausted resolution/error = %q/%v", resolution, err)
		}
		assertTerminalTaskAndItem(t, ctx, pool, lease.TaskID, "dead_letter", "dialogue", "temporarily_unavailable")
		assertNoDialogueArtifacts(t, ctx, pool, lease.RunItemID)
	})

	t.Run("permanent dialogue failure fails item without artifacts", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		insertQueueTask(t, ctx, pool, queue.Dialogue, now, now)
		lease := mustClaim(t, ctx, queueStore, queue.Dialogue, "permanent-dialogue-worker")
		failure := handlerFailure(t, recovery.Permanent, domain.FailureStageDialogue, "invalid_context")
		resolution, err := recoverer.ResolveFailure(ctx, recovery.FailureRequest{
			Lease: lease, Failure: failure,
		})
		if err != nil || resolution != recovery.ResolutionFailed {
			t.Fatalf("permanent dialogue resolution/error = %q/%v", resolution, err)
		}
		assertTerminalTaskAndItem(t, ctx, pool, lease.TaskID, "failed", "dialogue", "invalid_context")
		assertNoDialogueArtifacts(t, ctx, pool, lease.RunItemID)
	})

	t.Run("permanent judge failure fails item", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		insertQueueTask(t, ctx, pool, queue.Judge, now, now)
		lease := mustClaim(t, ctx, queueStore, queue.Judge, "judge-worker")
		failure := handlerFailure(t, recovery.Permanent, domain.FailureStageJudge, "invalid_response")
		resolution, err := recoverer.ResolveFailure(ctx, recovery.FailureRequest{
			Lease: lease, Failure: failure,
		})
		if err != nil || resolution != recovery.ResolutionFailed {
			t.Fatalf("permanent resolution/error = %q/%v", resolution, err)
		}
		assertTerminalTaskAndItem(t, ctx, pool, lease.TaskID, "failed", "judge", "invalid_response")
	})

	t.Run("expired lease requeues and fences stale owner", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		lease := insertExpiredLease(t, ctx, pool, queue.Dialogue, 1, "abandoned-worker")
		summary, err := recoverer.ReapExpired(ctx)
		if err != nil || summary.Requeued != 1 || summary.DeadLetter != 0 {
			t.Fatalf("reap summary/error = %+v/%v", summary, err)
		}
		if _, err := queueStore.Heartbeat(ctx, queue.HeartbeatRequest{
			Lease: lease, LeaseDuration: policy.TaskLease,
		}); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("stale heartbeat error = %v", err)
		}
		failure := handlerFailure(t, recovery.Permanent, domain.FailureStageDialogue, "abandoned")
		if _, err := recoverer.ResolveFailure(ctx, recovery.FailureRequest{
			Lease: lease, Failure: failure,
		}); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("stale failure error = %v", err)
		}
	})

	t.Run("expired exhausted lease dead letters item", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		lease := insertExpiredLease(t, ctx, pool, queue.Dialogue, policy.MaxAttempts, "exhausted-owner")
		summary, err := recoverer.ReapExpired(ctx)
		if err != nil || summary.DeadLetter != 1 || summary.Requeued != 0 {
			t.Fatalf("exhausted reap summary/error = %+v/%v", summary, err)
		}
		assertTerminalTaskAndItem(t, ctx, pool, lease.TaskID, "dead_letter", "queue", "lease_expired")
	})

	noGrace := policy
	noGrace.ReclaimGrace = 0
	eagerRecoverer, err := pgstore.NewTaskRecovery(pool, noGrace, recovery.NoJitter{})
	if err != nil {
		t.Fatalf("create eager task recovery: %v", err)
	}

	t.Run("heartbeat extension protects lease from reaper", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		databaseNow := databaseTime(t, ctx, pool)
		originalExpiry := databaseNow.Add(500 * time.Millisecond)
		lease := insertLeasedTask(t, ctx, pool, queue.Dialogue, 1, "heartbeat-owner", databaseNow.Add(-time.Minute), originalExpiry)
		if _, err := queueStore.Heartbeat(ctx, queue.HeartbeatRequest{Lease: lease, LeaseDuration: policy.TaskLease}); err != nil {
			t.Fatalf("extend current lease: %v", err)
		}
		for databaseTime(t, ctx, pool).Before(originalExpiry) {
			time.Sleep(20 * time.Millisecond)
		}
		summary, err := eagerRecoverer.ReapExpired(ctx)
		if err != nil || summary.Count() != 0 {
			t.Fatalf("protected reap summary/error = %+v/%v", summary, err)
		}
	})

	t.Run("expired lease cannot be extended", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		lease := insertExpiredLease(t, ctx, pool, queue.Dialogue, 1, "late-owner")
		if _, err := queueStore.Heartbeat(ctx, queue.HeartbeatRequest{Lease: lease, LeaseDuration: policy.TaskLease}); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("late heartbeat error = %v", err)
		}
	})

	t.Run("terminal writer and reaper have one winner", func(t *testing.T) {
		safe, err := domain.NewSafeFailure(domain.FailureStageDialogue, "invalid_response")
		if err != nil {
			t.Fatalf("terminal safe failure: %v", err)
		}
		outcome, err := queue.Failed(digest32('r'), safe)
		if err != nil {
			t.Fatalf("terminal outcome: %v", err)
		}
		// The writer lands before, around and after the lease expiry while the
		// reaper polls continuously. Exactly one of them may own the outcome.
		for attempt := range 12 {
			resetQueueGraph(t, ctx, pool)
			databaseNow := databaseTime(t, ctx, pool)
			lease := insertLeasedTask(t, ctx, pool, queue.Dialogue, 1, "race-owner", databaseNow.Add(-time.Minute), databaseNow.Add(40*time.Millisecond))
			terminalResult := make(chan error, 1)
			go func() {
				time.Sleep(time.Duration(attempt) * 5 * time.Millisecond)
				terminalResult <- failTaskAndItem(ctx, pool, queueStore, lease, outcome)
			}()
			reaped := 0
			deadline := time.Now().Add(250 * time.Millisecond)
			for time.Now().Before(deadline) {
				summary, reapErr := eagerRecoverer.ReapExpired(ctx)
				if reapErr != nil {
					t.Fatalf("reap: %v", reapErr)
				}
				reaped += summary.Count()
			}
			terminalErr := <-terminalResult
			if (terminalErr == nil) == (reaped == 1) || reaped > 1 {
				t.Fatalf("attempt %d: terminal error = %v, reaped = %d", attempt, terminalErr, reaped)
			}
			if terminalErr != nil && !errors.Is(terminalErr, queue.ErrLeaseLost) {
				t.Fatalf("attempt %d: terminal loser error = %v", attempt, terminalErr)
			}
		}
	})

	t.Run("reaper batch is bounded", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		for index := 0; index < policy.ReaperBatch+1; index++ {
			insertExpiredLease(t, ctx, pool, queue.Dialogue, 1, "batch-owner")
		}
		summary, err := recoverer.ReapExpired(ctx)
		if err != nil || summary.Count() != policy.ReaperBatch {
			t.Fatalf("batch summary/error = %+v/%v", summary, err)
		}
		var leased int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM tasks WHERE status = 'leased'").Scan(&leased); err != nil || leased != 1 {
			t.Fatalf("leased after batch = %d/%v", leased, err)
		}
	})
}

func failTaskAndItem(ctx context.Context, pool *pgxpool.Pool, store *pgstore.TaskQueue, lease queue.Lease, outcome queue.TerminalOutcome) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := store.Terminal(ctx, tx, queue.TerminalRequest{Lease: lease, Outcome: outcome}); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE run_items SET status = 'failed', failure_stage = 'dialogue',
			failure_code = 'invalid_response', completed_at = clock_timestamp()
		WHERE id = $1
	`, lease.RunItemID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func assertNoDialogueArtifacts(t *testing.T, ctx context.Context, pool *pgxpool.Pool, itemID uuid.UUID) {
	t.Helper()
	var dialogues, judges int
	if err := pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM dialogues WHERE run_item_id = $1),
			(SELECT count(*) FROM tasks WHERE kind = 'judge' AND run_item_id = $1)
	`, itemID).Scan(&dialogues, &judges); err != nil {
		t.Fatal(err)
	}
	if dialogues != 0 || judges != 0 {
		t.Fatalf("dialogue/judge artifacts = %d/%d", dialogues, judges)
	}
}

func mustClaim(t *testing.T, ctx context.Context, store *pgstore.TaskQueue, kind queue.Kind, worker string) queue.Lease {
	t.Helper()
	lease, found, err := store.Claim(ctx, queue.ClaimRequest{Kind: kind, WorkerID: worker, LeaseDuration: recovery.DefaultPolicy().TaskLease})
	if err != nil || !found {
		t.Fatalf("claim %s = %t/%v", kind, found, err)
	}
	return lease
}

func handlerFailure(t *testing.T, retryability recovery.Retryability, stage domain.FailureStage, code domain.FailureCode) *recovery.HandlerFailure {
	t.Helper()
	safe, err := domain.NewSafeFailure(stage, code)
	if err != nil {
		t.Fatalf("safe failure: %v", err)
	}
	failure, err := recovery.NewHandlerFailure(retryability, safe)
	if err != nil {
		t.Fatalf("handler failure: %v", err)
	}
	return failure
}

func insertExpiredLease(t *testing.T, ctx context.Context, pool *pgxpool.Pool, kind queue.Kind, attempts int, worker string) queue.Lease {
	t.Helper()
	now := databaseTime(t, ctx, pool)
	return insertLeasedTask(t, ctx, pool, kind, attempts, worker, now.Add(-2*time.Minute), now.Add(-30*time.Second))
}

func insertLeasedTask(t *testing.T, ctx context.Context, pool *pgxpool.Pool, kind queue.Kind, attempts int, worker string, startedAt, expiresAt time.Time) queue.Lease {
	t.Helper()
	taskID := insertQueueTask(t, ctx, pool, kind, startedAt, startedAt.Add(-time.Minute))
	if _, err := pool.Exec(ctx, `
		UPDATE tasks
		SET status = 'leased', attempts = $2::integer, lease_token = $2::bigint,
			leased_worker = $3, lease_started_at = $4, lease_expires_at = $5,
			next_attempt_at = NULL, updated_at = $4
		WHERE id = $1
	`, taskID, attempts, worker, startedAt, expiresAt); err != nil {
		t.Fatalf("lease recovery task: %v", err)
	}
	var lease queue.Lease
	var dialogueID *uuid.UUID
	var token int64
	if err := pool.QueryRow(ctx, `
		SELECT id, run_id, run_item_id, dialogue_id, kind, leased_worker,
			lease_token, attempts, lease_started_at, lease_expires_at
		FROM tasks WHERE id = $1
	`, taskID).Scan(&lease.TaskID, &lease.RunID, &lease.RunItemID, &dialogueID, &lease.Kind,
		&lease.WorkerID, &token, &lease.Attempt, &lease.StartedAt, &lease.ExpiresAt); err != nil {
		t.Fatalf("read recovery lease: %v", err)
	}
	lease.DialogueID = dialogueID
	lease.Token = uint64(token)
	return lease
}

func assertTaskState(t *testing.T, ctx context.Context, pool *pgxpool.Pool, taskID uuid.UUID, status string, attempts int, token int64, earliest, latest time.Time) {
	t.Helper()
	var gotStatus string
	var gotAttempts int
	var gotToken int64
	var nextAttempt time.Time
	var worker *string
	if err := pool.QueryRow(ctx, `
		SELECT status, attempts, lease_token, next_attempt_at, leased_worker
		FROM tasks WHERE id = $1
	`, taskID).Scan(&gotStatus, &gotAttempts, &gotToken, &nextAttempt, &worker); err != nil {
		t.Fatalf("read task state: %v", err)
	}
	if gotStatus != status || gotAttempts != attempts || gotToken != token || nextAttempt.Before(earliest) || nextAttempt.After(latest) || worker != nil {
		t.Fatalf("task state = %s/%d/%d/%v/%v", gotStatus, gotAttempts, gotToken, nextAttempt, worker)
	}
}

func assertTerminalTaskAndItem(t *testing.T, ctx context.Context, pool *pgxpool.Pool, taskID uuid.UUID, status, stage, code string) {
	t.Helper()
	var taskStatus string
	var itemStatus string
	var gotStage string
	var gotCode string
	var digest []byte
	var worker *string
	if err := pool.QueryRow(ctx, `
		SELECT task.status, item.status, task.last_error_stage, task.last_error_code,
			task.terminal_digest, task.leased_worker
		FROM tasks AS task JOIN run_items AS item ON item.id = task.run_item_id
		WHERE task.id = $1
	`, taskID).Scan(&taskStatus, &itemStatus, &gotStage, &gotCode, &digest, &worker); err != nil {
		t.Fatalf("read terminal task/item: %v", err)
	}
	if taskStatus != status || itemStatus != "failed" || gotStage != stage || gotCode != code || len(digest) != 32 || worker != nil {
		t.Fatalf("terminal task/item = %s/%s/%s/%s/digest%d/%v", taskStatus, itemStatus, gotStage, gotCode, len(digest), worker)
	}
}

func databaseTime(t *testing.T, ctx context.Context, pool *pgxpool.Pool) time.Time {
	t.Helper()
	var now time.Time
	if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		t.Fatalf("read database time: %v", err)
	}
	return now
}
