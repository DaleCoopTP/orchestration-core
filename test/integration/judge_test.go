//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	appjudge "github.com/DaleCoopTP/orchestration-core/internal/application/judge"
	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func assertJudgeProcessing(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	for _, verdict := range []string{"pass", "fail"} {
		verdict := verdict
		t.Run(verdict+" success bundle is atomic", func(t *testing.T) {
			lease, now := prepareJudgeLease(t, ctx, pool, "judge-"+verdict, 3)
			score := 100
			if verdict == "fail" {
				score = 0
			}
			service := appjudge.NewService(
				pgstore.NewJudgeStore(pool), pgstore.NewJudgeStore(pool),
				integrationJudge{verdict: verdict, score: score}, judgeIDSource{uuid.New()}, judgeTestClock{now.Add(time.Second)},
			)
			if err := service.Handle(ctx, lease); err != nil {
				t.Fatal(err)
			}
			assertJudgeTerminal(t, ctx, pool, lease, verdict)
		})
	}

	t.Run("rollback and fencing leave base state", func(t *testing.T) {
		lease, now := prepareJudgeLease(t, ctx, pool, "judge-fencing", 3)
		store := pgstore.NewJudgeStore(pool)
		success := judgeSuccess(t, lease, uuid.New(), "pass", now.Add(time.Second))
		conflicting := success
		conflicting.DialogueID = uuid.New()
		if err := store.CommitJudge(ctx, conflicting); !errors.Is(err, appjudge.ErrIntegrity) {
			t.Fatalf("invalid dialogue commit = %v", err)
		}
		assertJudgeBaseState(t, ctx, pool, lease)
		stale := success
		stale.Lease.Token++
		if err := store.CommitJudge(ctx, stale); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("stale commit = %v", err)
		}
		if _, err := pool.Exec(ctx, `
			UPDATE tasks SET created_at=clock_timestamp()-interval '2 seconds',
				lease_started_at=clock_timestamp()-interval '2 seconds',
				lease_expires_at=clock_timestamp()-interval '1 second', updated_at=clock_timestamp()
			WHERE id=$1
		`, lease.TaskID); err != nil {
			t.Fatal(err)
		}
		if err := store.CommitJudge(ctx, success); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("expired commit = %v", err)
		}
		assertJudgeBaseState(t, ctx, pool, lease)
	})

	t.Run("exact concurrent replay accepted and conflict rejected", func(t *testing.T) {
		lease, now := prepareJudgeLease(t, ctx, pool, "judge-replay", 3)
		store := pgstore.NewJudgeStore(pool)
		success := judgeSuccess(t, lease, uuid.New(), "pass", now.Add(time.Second))
		start := make(chan struct{})
		results := make(chan error, 2)
		var group sync.WaitGroup
		for range 2 {
			group.Add(1)
			go func() { defer group.Done(); <-start; results <- store.CommitJudge(ctx, success) }()
		}
		close(start)
		group.Wait()
		close(results)
		for err := range results {
			if err != nil {
				t.Fatalf("exact replay = %v", err)
			}
		}
		assertJudgeTerminal(t, ctx, pool, lease, "pass")
		conflict := success
		conflict.EvaluationID = uuid.New()
		conflict.Verdict = "fail"
		conflict.ScoreBasisPoints = 0
		conflict.ValidatedResponse, conflict.ResponseDigest = judgeResponse(t, lease, "fail", 0)
		if err := store.CommitJudge(ctx, conflict); !errors.Is(err, appjudge.ErrIntegrity) {
			t.Fatalf("conflicting replay = %v", err)
		}
	})

	t.Run("technical failure effects are exact", func(t *testing.T) {
		for _, test := range []struct {
			name     string
			attempts int
			failure  recovery.Retryability
			wantTask string
			wantItem string
		}{
			{"permanent", 3, recovery.Permanent, "failed", "failed"},
			{"retry", 3, recovery.Retryable, "pending", "dialogue_done"},
			{"dead_letter", 1, recovery.Retryable, "dead_letter", "failed"},
		} {
			t.Run(test.name, func(t *testing.T) {
				lease, now := prepareJudgeLease(t, ctx, pool, "judge-"+test.name, test.attempts)
				safe, _ := domain.NewSafeFailure(domain.FailureStageJudge, "invalid_response")
				failure, _ := recovery.NewHandlerFailure(test.failure, safe)
				request := recovery.FailureRequest{Lease: lease, Now: now.Add(time.Second), Failure: failure}
				if test.failure == recovery.Retryable {
					request.NextAttemptAt = now.Add(3 * time.Second)
				}
				store, _ := pgstore.NewTaskRecovery(pool, recovery.DefaultPolicy(), recovery.NoJitter{})
				if _, err := store.ResolveFailure(ctx, request); err != nil {
					t.Fatal(err)
				}
				var taskStatus, itemStatus string
				var evaluations int
				if err := pool.QueryRow(ctx, `SELECT task.status,item.status,(SELECT count(*) FROM evaluations WHERE judge_task_id=task.id) FROM tasks task JOIN run_items item ON item.id=task.run_item_id WHERE task.id=$1`, lease.TaskID).Scan(&taskStatus, &itemStatus, &evaluations); err != nil {
					t.Fatal(err)
				}
				if taskStatus != test.wantTask || itemStatus != test.wantItem || evaluations != 0 {
					t.Fatalf("effects = %s/%s/%d", taskStatus, itemStatus, evaluations)
				}
			})
		}
	})

	t.Run("queue kinds remain isolated", func(t *testing.T) {
		judgeLease, now := prepareJudgeLease(t, ctx, pool, "judge-role", 3)
		runID, itemID, taskID := uuid.New(), uuid.New(), uuid.New()
		insertRunningRun(t, ctx, pool, runID.String(), "role-"+runID.String())
		insertPendingItem(t, ctx, pool, itemID.String(), runID.String(), 0, 0)
		insertPendingTask(t, ctx, pool, taskID.String(), "dialogue", runID.String(), itemID.String(), "")
		dialogueLease, found, err := pgstore.NewTaskQueue(pool).Claim(ctx, queue.ClaimRequest{Kind: queue.Dialogue, WorkerID: "dialogue-role", Now: now, LeaseDuration: time.Minute})
		if err != nil || !found || dialogueLease.Kind != queue.Dialogue || dialogueLease.TaskID != taskID {
			t.Fatalf("dialogue claim = %#v/%t/%v", dialogueLease, found, err)
		}
		if judgeLease.Kind != queue.Judge {
			t.Fatalf("judge claim kind = %s", judgeLease.Kind)
		}
	})
}

func prepareJudgeLease(t *testing.T, ctx context.Context, pool *pgxpool.Pool, worker string, maxAttempts int) (queue.Lease, time.Time) {
	t.Helper()
	dialogueLease, now := prepareDialogueLease(t, ctx, pool, "dialogue-for-"+worker)
	dialogueID, judgeTaskID := uuid.New(), uuid.New()
	if err := pgstore.NewDialogueStore(pool).CommitDialogue(ctx, dialogueSuccess(t, dialogueLease, dialogueID, judgeTaskID, now.Add(time.Second))); err != nil {
		t.Fatal(err)
	}
	if maxAttempts != queue.DefaultMaxAttempts {
		if _, err := pool.Exec(ctx, `UPDATE tasks SET max_attempts=$2 WHERE id=$1`, judgeTaskID, maxAttempts); err != nil {
			t.Fatal(err)
		}
	}
	claimAt := now.Add(2 * time.Second)
	lease, found, err := pgstore.NewTaskQueue(pool).Claim(ctx, queue.ClaimRequest{Kind: queue.Judge, WorkerID: worker, Now: claimAt, LeaseDuration: time.Minute})
	if err != nil || !found {
		t.Fatalf("judge claim = %t/%v", found, err)
	}
	return lease, claimAt
}

func judgeSuccess(t *testing.T, lease queue.Lease, evaluationID uuid.UUID, verdict string, completedAt time.Time) appjudge.Success {
	t.Helper()
	wireScore := 100
	basisPoints := 10000
	if verdict == "fail" {
		wireScore, basisPoints = 0, 0
	}
	encoded, digest := judgeResponse(t, lease, verdict, wireScore)
	return appjudge.Success{
		Lease: lease, EvaluationID: evaluationID, DialogueID: *lease.DialogueID,
		ResponseVersion: appjudge.ResponseVersionV1, ValidatedResponse: encoded, ResponseDigest: digest,
		Verdict: verdict, ScoreBasisPoints: basisPoints, CompletedAt: completedAt,
	}
}

func judgeResponse(t *testing.T, lease queue.Lease, verdict string, score int) ([]byte, [32]byte) {
	t.Helper()
	response := appjudge.ValidatedResponse{
		Schema: appjudge.ResponseSchemaV1, Protocol: inference.ProtocolV1,
		Identity: inference.Identity{RunID: lease.RunID.String(), ItemID: lease.RunItemID.String(), DialogueID: lease.DialogueID.String(), Turn: 0},
		Verdict:  inference.Verdict{Code: verdict, Score: score},
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		t.Fatal(err)
	}
	return encoded, appjudge.ResponseDigest(encoded)
}

func assertJudgeTerminal(t *testing.T, ctx context.Context, pool *pgxpool.Pool, lease queue.Lease, verdict string) {
	t.Helper()
	var taskStatus, itemStatus, gotVerdict string
	var terminalDigest, responseDigest []byte
	var score int
	if err := pool.QueryRow(ctx, `
		SELECT task.status,item.status,evaluation.verdict,evaluation.score_basis_points,
			task.terminal_digest,evaluation.response_digest
		FROM tasks task JOIN run_items item ON item.id=task.run_item_id
		JOIN evaluations evaluation ON evaluation.judge_task_id=task.id WHERE task.id=$1
	`, lease.TaskID).Scan(&taskStatus, &itemStatus, &gotVerdict, &score, &terminalDigest, &responseDigest); err != nil {
		t.Fatal(err)
	}
	wantScore := 10000
	if verdict == "fail" {
		wantScore = 0
	}
	if taskStatus != "done" || itemStatus != "scored" || gotVerdict != verdict || score != wantScore || !bytes.Equal(terminalDigest, responseDigest) {
		t.Fatalf("terminal = %s/%s/%s/%d", taskStatus, itemStatus, gotVerdict, score)
	}
}

func assertJudgeBaseState(t *testing.T, ctx context.Context, pool *pgxpool.Pool, lease queue.Lease) {
	t.Helper()
	var taskStatus, itemStatus string
	var evaluations int
	if err := pool.QueryRow(ctx, `SELECT task.status,item.status,(SELECT count(*) FROM evaluations WHERE judge_task_id=task.id) FROM tasks task JOIN run_items item ON item.id=task.run_item_id WHERE task.id=$1`, lease.TaskID).Scan(&taskStatus, &itemStatus, &evaluations); err != nil {
		t.Fatal(err)
	}
	if taskStatus != "leased" || itemStatus != "dialogue_done" || evaluations != 0 {
		t.Fatalf("base = %s/%s/%d", taskStatus, itemStatus, evaluations)
	}
}

type integrationJudge struct {
	verdict string
	score   int
}

func (a integrationJudge) Judge(_ context.Context, request inference.JudgeRequest) (inference.JudgeResponse, error) {
	return inference.JudgeResponse{Protocol: request.Protocol, Identity: request.Identity, Verdict: inference.Verdict{Code: a.verdict, Score: a.score}}, nil
}

type judgeIDSource struct{ value uuid.UUID }

func (s judgeIDSource) NewID() (uuid.UUID, error) { return s.value, nil }

type judgeTestClock struct{ value time.Time }

func (c judgeTestClock) Now() time.Time { return c.value }
