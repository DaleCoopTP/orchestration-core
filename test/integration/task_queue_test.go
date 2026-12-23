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
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func assertTaskQueueLifecycle(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	now := databaseTime(t, ctx, pool)
	store := pgstore.NewTaskQueue(pool)

	t.Run("empty and future queue return no work", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		if _, found, err := store.Claim(ctx, claim(queue.Dialogue, "worker-empty")); err != nil || found {
			t.Fatalf("empty claim found/error = %t/%v", found, err)
		}
		insertQueueTask(t, ctx, pool, queue.Dialogue, now.Add(time.Hour), now)
		if _, found, err := store.Claim(ctx, claim(queue.Dialogue, "worker-future")); err != nil || found {
			t.Fatalf("future claim found/error = %t/%v", found, err)
		}
	})

	t.Run("one task has one current owner", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		insertQueueTask(t, ctx, pool, queue.Dialogue, now, now)
		start := make(chan struct{})
		type result struct {
			lease queue.Lease
			found bool
			err   error
		}
		results := make(chan result, 2)
		for _, worker := range []string{"worker-one", "worker-two"} {
			worker := worker
			go func() {
				<-start
				lease, found, err := store.Claim(ctx, claim(queue.Dialogue, worker))
				results <- result{lease: lease, found: found, err: err}
			}()
		}
		close(start)
		found := 0
		for range 2 {
			result := <-results
			if result.err != nil {
				t.Fatalf("concurrent claim: %v", result.err)
			}
			if result.found {
				found++
				if result.lease.Attempt != 1 || result.lease.Token != 1 {
					t.Fatalf("first lease attempt/token = %d/%d", result.lease.Attempt, result.lease.Token)
				}
			}
		}
		if found != 1 {
			t.Fatalf("successful claims = %d, want 1", found)
		}
	})

	t.Run("lease interval follows the database clock", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		before := databaseTime(t, ctx, pool)
		insertQueueTask(t, ctx, pool, queue.Dialogue, before, before)
		lease, found, err := store.Claim(ctx, claim(queue.Dialogue, "clock-worker"))
		if err != nil || !found {
			t.Fatalf("claim = %t/%v", found, err)
		}
		after := databaseTime(t, ctx, pool)
		if lease.StartedAt.Before(before) || lease.StartedAt.After(after) || !lease.ExpiresAt.Equal(lease.StartedAt.Add(time.Minute)) {
			t.Fatalf("lease %v..%v is not anchored to database time %v..%v", lease.StartedAt, lease.ExpiresAt, before, after)
		}
	})

	t.Run("two workers claim two different tasks", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		insertQueueTask(t, ctx, pool, queue.Dialogue, now, now)
		insertQueueTask(t, ctx, pool, queue.Dialogue, now, now)
		start := make(chan struct{})
		leases := make(chan queue.Lease, 2)
		errorsChannel := make(chan error, 2)
		for _, worker := range []string{"worker-a", "worker-b"} {
			worker := worker
			go func() {
				<-start
				lease, found, err := store.Claim(ctx, claim(queue.Dialogue, worker))
				if err == nil && !found {
					err = errors.New("no task claimed")
				}
				leases <- lease
				errorsChannel <- err
			}()
		}
		close(start)
		first := <-leases
		second := <-leases
		for range 2 {
			if err := <-errorsChannel; err != nil {
				t.Fatalf("claim one of two tasks: %v", err)
			}
		}
		if first.TaskID == second.TaskID {
			t.Fatalf("workers claimed the same task %s", first.TaskID)
		}
	})

	t.Run("locked oldest task does not block next eligible", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		oldest := insertQueueTask(t, ctx, pool, queue.Dialogue, now.Add(-time.Minute), now.Add(-time.Minute))
		next := insertQueueTask(t, ctx, pool, queue.Dialogue, now, now)
		lockTx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin task lock: %v", err)
		}
		defer func() { _ = lockTx.Rollback(ctx) }()
		if _, err := lockTx.Exec(ctx, "SELECT id FROM tasks WHERE id = $1 FOR UPDATE", oldest); err != nil {
			t.Fatalf("lock oldest task: %v", err)
		}
		lease, found, err := store.Claim(ctx, claim(queue.Dialogue, "worker-next"))
		if err != nil || !found || lease.TaskID != next {
			t.Fatalf("claim with oldest locked = %s/%t/%v, want %s", lease.TaskID, found, err, next)
		}
	})

	t.Run("dialogue and judge queues are isolated", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		dialogueTask := insertQueueTask(t, ctx, pool, queue.Dialogue, now, now)
		judgeTask := insertQueueTask(t, ctx, pool, queue.Judge, now, now)
		judgeLease, found, err := store.Claim(ctx, claim(queue.Judge, "judge-worker"))
		if err != nil || !found || judgeLease.TaskID != judgeTask || judgeLease.Kind != queue.Judge {
			t.Fatalf("judge claim = %+v/%t/%v", judgeLease, found, err)
		}
		dialogueLease, found, err := store.Claim(ctx, claim(queue.Dialogue, "dialogue-worker"))
		if err != nil || !found || dialogueLease.TaskID != dialogueTask || dialogueLease.Kind != queue.Dialogue {
			t.Fatalf("dialogue claim = %+v/%t/%v", dialogueLease, found, err)
		}
	})

	t.Run("heartbeat and terminal writes require current lease", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		insertQueueTask(t, ctx, pool, queue.Dialogue, now, now)
		lease, found, err := store.Claim(ctx, claim(queue.Dialogue, "current-worker"))
		if err != nil || !found {
			t.Fatalf("claim heartbeat task = %t/%v", found, err)
		}
		expiresAt, err := store.Heartbeat(ctx, queue.HeartbeatRequest{Lease: lease, LeaseDuration: 2 * time.Minute})
		if err != nil || !expiresAt.After(lease.ExpiresAt) {
			t.Fatalf("heartbeat expiry/error = %v/%v", expiresAt, err)
		}
		if _, err := store.Heartbeat(ctx, queue.HeartbeatRequest{Lease: lease, LeaseDuration: time.Minute}); !errors.Is(err, queue.ErrInvalidLeaseInterval) {
			t.Fatalf("non-extending heartbeat error = %v", err)
		}
		wrongWorker := lease
		wrongWorker.WorkerID = "wrong-worker"
		if _, err := store.Heartbeat(ctx, queue.HeartbeatRequest{Lease: wrongWorker, LeaseDuration: 3 * time.Minute}); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("wrong-worker heartbeat error = %v", err)
		}
		stale := lease
		stale.Token++
		if _, err := store.Heartbeat(ctx, queue.HeartbeatRequest{Lease: stale, LeaseDuration: 3 * time.Minute}); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("stale-token heartbeat error = %v", err)
		}
		digest := digest32('f')
		failure, err := domain.NewSafeFailure(domain.FailureStageDialogue, "invalid_response")
		if err != nil {
			t.Fatalf("safe failure: %v", err)
		}
		outcome, err := queue.Failed(digest, failure)
		if err != nil {
			t.Fatalf("failed outcome: %v", err)
		}
		terminalTx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin terminal transaction: %v", err)
		}
		defer func() { _ = terminalTx.Rollback(ctx) }()
		if _, err := store.Terminal(ctx, terminalTx, queue.TerminalRequest{Lease: wrongWorker, Outcome: outcome}); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("wrong-worker terminal error = %v", err)
		}
		if _, err := store.Terminal(ctx, terminalTx, queue.TerminalRequest{Lease: stale, Outcome: outcome}); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("stale-token terminal error = %v", err)
		}
		if result, err := store.Terminal(ctx, terminalTx, queue.TerminalRequest{Lease: lease, Outcome: outcome}); err != nil || result != queue.TerminalApplied {
			t.Fatalf("current terminal result/error = %q/%v", result, err)
		}
	})

	t.Run("terminal replay distinguishes identical and conflicting outcomes", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		insertQueueTask(t, ctx, pool, queue.Dialogue, now, now)
		lease, found, err := store.Claim(ctx, claim(queue.Dialogue, "replay-worker"))
		if err != nil || !found {
			t.Fatalf("claim replay task = %t/%v", found, err)
		}
		terminalTx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin replay transaction: %v", err)
		}
		defer func() { _ = terminalTx.Rollback(ctx) }()
		request := queue.TerminalRequest{Lease: lease, Outcome: queue.Done(digest32('a'))}
		if result, err := store.Terminal(ctx, terminalTx, request); err != nil || result != queue.TerminalApplied {
			t.Fatalf("initial terminal result/error = %q/%v", result, err)
		}
		if result, err := store.Terminal(ctx, terminalTx, request); err != nil || result != queue.TerminalAlreadyApplied {
			t.Fatalf("identical replay result/error = %q/%v", result, err)
		}
		request.Outcome = queue.Done(digest32('b'))
		if _, err := store.Terminal(ctx, terminalTx, request); !errors.Is(err, queue.ErrTerminalConflict) {
			t.Fatalf("conflicting replay error = %v", err)
		}
		wrongWorker := request
		wrongWorker.Lease.WorkerID = "other-worker"
		if _, err := store.Terminal(ctx, terminalTx, wrongWorker); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("wrong-worker replay error = %v", err)
		}
	})
}

func claim(kind queue.Kind, worker string) queue.ClaimRequest {
	return queue.ClaimRequest{Kind: kind, WorkerID: worker, LeaseDuration: time.Minute}
}

func resetQueueGraph(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(ctx, "DELETE FROM runs"); err != nil {
		t.Fatalf("reset queue graph: %v", err)
	}
}

func insertQueueTask(t *testing.T, ctx context.Context, pool *pgxpool.Pool, kind queue.Kind, eligibleAt, createdAt time.Time) uuid.UUID {
	t.Helper()
	runID := uuid.New()
	itemID := uuid.New()
	taskID := uuid.New()
	insertRunningRun(t, ctx, pool, runID.String(), "queue-"+runID.String())
	insertPendingItem(t, ctx, pool, itemID.String(), runID.String(), 0, 0)
	var dialogueID *uuid.UUID
	if kind == queue.Judge {
		dialogueTaskID := uuid.New()
		dialogue := uuid.New()
		digest := digest32('d')
		if _, err := pool.Exec(ctx, `
			INSERT INTO tasks (
				id, kind, run_id, run_item_id, status, attempts, max_attempts,
				lease_token, terminal_worker, terminal_at, terminal_digest, created_at, updated_at
			) VALUES ($1, 'dialogue', $2, $3, 'done', 1, 3, 1, 'fixture-worker', $4, $5, $4, $4)
		`, dialogueTaskID, runID, itemID, createdAt, digest[:]); err != nil {
			t.Fatalf("insert completed dialogue task: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			UPDATE run_items SET status = 'dialogue_done', dialogue_completed_at = clock_timestamp() WHERE id = $1
		`, itemID); err != nil {
			t.Fatalf("mark queue item dialogue done: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO dialogues (
				id, run_id, run_item_id, dialogue_task_id, successful_attempt,
				transcript_version, transcript, transcript_digest, stop_reason,
				completed_turn_pairs, completed_at
			) VALUES ($1, $2, $3, $4, 1, '1', '{"pairs":[]}', $5, 'turn_cap', 1, $6)
		`, dialogue, runID, itemID, dialogueTaskID, digest[:], createdAt); err != nil {
			t.Fatalf("insert queue dialogue: %v", err)
		}
		dialogueID = &dialogue
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO tasks (
			id, kind, run_id, run_item_id, dialogue_id, status, attempts,
			max_attempts, lease_token, next_attempt_at, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, 'pending', 0, 3, 0, $6, $7, $7)
	`, taskID, kind, runID, itemID, dialogueID, eligibleAt, createdAt); err != nil {
		t.Fatalf("insert queue %s task: %v", kind, err)
	}
	return taskID
}

func digest32(value byte) [32]byte {
	var digest [32]byte
	for index := range digest {
		digest[index] = value
	}
	return digest
}
