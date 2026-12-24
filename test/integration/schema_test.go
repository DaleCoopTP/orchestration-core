//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

func TestPostgreSQL16Schema(t *testing.T) {
	if os.Getenv("CI") == "" {
		testcontainers.SkipIfProviderIsNotHealthy(t)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	container, err := tcpostgres.Run(
		ctx,
		"postgres:16-alpine",
		tcpostgres.WithDatabase("orchestration"),
		tcpostgres.WithUsername("orchestration"),
		tcpostgres.WithPassword("integration-only"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		t.Fatalf("start PostgreSQL 16: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		if err := container.Terminate(cleanupCtx); err != nil {
			t.Errorf("terminate PostgreSQL 16: %v", err)
		}
	})

	databaseURL, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("build PostgreSQL connection string: %v", err)
	}

	pool, err := pgstore.Open(ctx, databaseURL)
	if err != nil {
		t.Fatalf("open PostgreSQL: %v", err)
	}
	defer pool.Close()
	if err := pgstore.Ping(ctx, pool); err != nil {
		t.Fatalf("ping PostgreSQL: %v", err)
	}

	assertPostgreSQL16(t, ctx, pool)
	assertVersionAndReadiness(t, ctx, pool, 0, false)

	if err := pgstore.Up(ctx, databaseURL); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	assertVersionAndReadiness(t, ctx, pool, pgstore.ExpectedSchemaVersion, true)
	assertTableSet(t, ctx, pool)
	assertConstraints(t, ctx, pool)
	assertTransactionRollback(t, ctx, pool)
	assertRunCreation(t, ctx, pool)
	assertTaskQueueLifecycle(t, ctx, pool)
	assertTaskRecovery(t, ctx, pool)
	assertWorkerSurvivesConnectionLoss(t, ctx, pool)
	assertDialogueProcessing(t, ctx, pool)
	assertJudgeProcessing(t, ctx, pool)
	assertFinalization(t, ctx, pool)
	assertObservabilitySampler(t, ctx, pool)
	assertSharedRateLimit(t, ctx, pool)
	assertFairQueue(t, ctx, pool)

	for range pgstore.ExpectedSchemaVersion {
		if err := pgstore.Down(ctx, databaseURL); err != nil {
			t.Fatalf("migrate down: %v", err)
		}
	}
	assertVersionAndReadiness(t, ctx, pool, 0, false)
	assertApplicationTablesAbsent(t, ctx, pool)

	if err := pgstore.Up(ctx, databaseURL); err != nil {
		t.Fatalf("migrate up after down: %v", err)
	}
	assertVersionAndReadiness(t, ctx, pool, pgstore.ExpectedSchemaVersion, true)
	assertTableSet(t, ctx, pool)
}

func assertObservabilitySampler(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	snapshot, err := pgstore.NewSamplerStore(pool).Sample(ctx)
	if err != nil {
		t.Fatalf("sample observability counts: %v", err)
	}
	if len(snapshot.Tasks) == 0 || len(snapshot.Runs) == 0 {
		t.Fatalf("empty observability sample: %#v", snapshot)
	}
	for _, count := range snapshot.Tasks {
		if count.Kind != "dialogue" && count.Kind != "judge" || count.Status != "pending" && count.Status != "leased" && count.Status != "done" && count.Status != "failed" && count.Status != "dead_letter" || count.Count < 0 {
			t.Fatalf("unsafe task sample: %#v", count)
		}
	}
	for _, count := range snapshot.Runs {
		if count.Status != "running" && count.Status != "aggregating" && count.Status != "completed" && count.Status != "failed" || count.Count < 0 {
			t.Fatalf("unsafe run sample: %#v", count)
		}
	}
}

func assertConstraints(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()

	ids := newIDSource()
	run1 := ids.next()
	run2 := ids.next()
	insertRunningRun(t, ctx, pool, run1, "request-one")
	insertRunningRun(t, ctx, pool, run2, "request-two")

	badHash := []byte("short")
	hash := bytes32('h')
	expectViolation(t, ctx, pool, "UPDATE runs SET status = 'created' WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET request_hash = $2 WHERE id = $1", run1, badHash)
	expectViolation(t, ctx, pool, "UPDATE runs SET seed_root = $2 WHERE id = $1", run1, badHash)
	expectViolation(t, ctx, pool, "UPDATE runs SET manifest_hash = $2 WHERE id = $1", run1, badHash)
	expectViolation(t, ctx, pool, "UPDATE runs SET profile_snapshot = NULL WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET profile_snapshot = '[]'::jsonb WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET failure_stage = 'create' WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET completed_at = transaction_timestamp() WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET finalization_worker = 'worker' WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET finalization_attempts = max_finalization_attempts + 1 WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET finalization_attempts = 1 WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET finalization_token = 1 WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET finalization_recovery_token = 1 WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET finalization_attempts = 1, finalization_token = 1 WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET status = 'aggregating' WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET status = 'completed', completed_at = transaction_timestamp(), next_finalization_at = NULL WHERE id = $1", run1)
	expectViolation(t, ctx, pool, "UPDATE runs SET status = 'completed', completed_at = transaction_timestamp(), next_finalization_at = NULL, final_digest = $2 WHERE id = $1", run1, badHash)
	expectViolation(t, ctx, pool, "UPDATE runs SET status = 'failed', completed_at = transaction_timestamp(), next_finalization_at = NULL, final_digest = $2 WHERE id = $1", run1, hash)
	expectViolation(t, ctx, pool, `
		INSERT INTO runs (
			id, status, idempotency_key, request_hash, profile_key, profile_version,
			profile_snapshot, seed_root, manifest_hash, next_finalization_at
		) SELECT $1, 'running', idempotency_key, request_hash, profile_key, profile_version,
			profile_snapshot, seed_root, manifest_hash, next_finalization_at
		FROM runs WHERE id = $2
	`, ids.next(), run1)

	leasedFinalizationRun := ids.next()
	insertRunningRun(t, ctx, pool, leasedFinalizationRun, "request-finalizing")
	if _, err := pool.Exec(ctx, `
		UPDATE runs
		SET status = 'aggregating', finalization_attempts = 1, finalization_token = 1,
			finalization_worker = 'finalizer',
			finalization_lease_expires_at = transaction_timestamp() + interval '2 minutes'
		WHERE id = $1
	`, leasedFinalizationRun); err != nil {
		t.Fatalf("acquire valid finalization shape: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE runs
		SET finalization_worker = NULL, finalization_lease_expires_at = NULL,
			finalization_attempts = max_finalization_attempts,
			finalization_token = max_finalization_attempts
		WHERE id = $1
	`, leasedFinalizationRun); err != nil {
		t.Fatalf("set valid exhausted unowned finalization shape: %v", err)
	}

	failedRun := ids.next()
	insertRunningRun(t, ctx, pool, failedRun, "request-failed")
	if _, err := pool.Exec(ctx, `
		UPDATE runs
		SET status = 'aggregating', finalization_attempts = 1, finalization_token = 1
		WHERE id = $1
	`, failedRun); err != nil {
		t.Fatalf("begin failed-run finalization: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE runs
		SET status = 'failed', failure_stage = 'finalization', failure_code = 'integrity',
			completed_at = transaction_timestamp(), next_finalization_at = NULL, final_digest = $2
		WHERE id = $1
	`, failedRun, hash); err != nil {
		t.Fatalf("mark run failed: %v", err)
	}
	assertSafeFailureRejected(t, ctx, pool, "runs", "id", failedRun, "failure_stage", "failure_code")

	item1 := ids.next()
	item2 := ids.next()
	insertPendingItem(t, ctx, pool, item1, run1, 0, 0)
	insertPendingItem(t, ctx, pool, item2, run2, 0, 0)

	expectViolation(t, ctx, pool, "UPDATE run_items SET status = 'unknown' WHERE id = $1", item1)
	expectViolation(t, ctx, pool, "UPDATE run_items SET item_seed = $2 WHERE id = $1", item1, badHash)
	expectViolation(t, ctx, pool, "UPDATE run_items SET failure_code = 'invalid' WHERE id = $1", item1)
	expectViolation(t, ctx, pool, "UPDATE run_items SET completed_at = transaction_timestamp() WHERE id = $1", item1)
	expectViolation(t, ctx, pool, "UPDATE run_items SET ordinal = -1 WHERE id = $1", item1)
	expectViolation(t, ctx, pool, "UPDATE run_items SET sample_index = -1 WHERE id = $1", item1)
	expectViolation(t, ctx, pool, `
		INSERT INTO run_items (id, run_id, ordinal, sample_index, item_seed, status)
		VALUES ($1, $2, 0, 1, $3, 'pending')
	`, ids.next(), run1, hash)
	expectViolation(t, ctx, pool, `
		INSERT INTO run_items (id, run_id, ordinal, sample_index, item_seed, status)
		VALUES ($1, $2, 1, 0, $3, 'pending')
	`, ids.next(), run1, hash)
	expectViolation(t, ctx, pool, `
		INSERT INTO run_items (id, run_id, ordinal, sample_index, item_seed, status)
		VALUES ($1, $2, 0, 0, $3, 'pending')
	`, ids.next(), ids.next(), hash)

	dialogueTask1 := ids.next()
	dialogueTask2 := ids.next()
	insertPendingTask(t, ctx, pool, dialogueTask1, "dialogue", run1, item1, "")
	insertPendingTask(t, ctx, pool, dialogueTask2, "dialogue", run2, item2, "")

	expectViolation(t, ctx, pool, "UPDATE tasks SET kind = 'finalize' WHERE id = $1", dialogueTask1)
	expectViolation(t, ctx, pool, "UPDATE tasks SET status = 'retrying' WHERE id = $1", dialogueTask1)
	expectViolation(t, ctx, pool, "UPDATE tasks SET max_attempts = 0 WHERE id = $1", dialogueTask1)
	expectViolation(t, ctx, pool, "UPDATE tasks SET attempts = -1 WHERE id = $1", dialogueTask1)
	expectViolation(t, ctx, pool, "UPDATE tasks SET attempts = max_attempts + 1 WHERE id = $1", dialogueTask1)
	expectViolation(t, ctx, pool, "UPDATE tasks SET attempts = 1 WHERE id = $1", dialogueTask1)
	expectViolation(t, ctx, pool, "UPDATE tasks SET lease_token = 1 WHERE id = $1", dialogueTask1)
	expectViolation(t, ctx, pool, "UPDATE tasks SET lease_token = -1 WHERE id = $1", dialogueTask1)
	expectViolation(t, ctx, pool, "UPDATE tasks SET leased_worker = 'worker' WHERE id = $1", dialogueTask1)
	expectViolation(t, ctx, pool, "UPDATE tasks SET next_attempt_at = NULL WHERE id = $1", dialogueTask1)
	expectViolation(t, ctx, pool, "UPDATE tasks SET last_error_stage = 'dialogue' WHERE id = $1", dialogueTask1)
	expectViolation(t, ctx, pool, `
		UPDATE tasks SET status = 'leased', attempts = 1, lease_token = 1,
			leased_worker = 'worker', lease_started_at = transaction_timestamp(),
			lease_expires_at = transaction_timestamp() + interval '1 minute'
		WHERE id = $1
	`, dialogueTask1)
	expectViolation(t, ctx, pool, `
		UPDATE tasks SET status = 'leased', attempts = 0, lease_token = 0,
			next_attempt_at = NULL, leased_worker = 'worker',
			lease_started_at = transaction_timestamp(),
			lease_expires_at = transaction_timestamp() + interval '1 minute'
		WHERE id = $1
	`, dialogueTask1)
	expectViolation(t, ctx, pool, `
		UPDATE tasks SET status = 'done', attempts = 0, lease_token = 0,
			next_attempt_at = NULL, terminal_at = transaction_timestamp(), terminal_digest = $2
		WHERE id = $1
	`, dialogueTask1, hash)
	expectViolation(t, ctx, pool, `
		UPDATE tasks SET status = 'done', attempts = 1, next_attempt_at = NULL,
			terminal_at = transaction_timestamp(), terminal_digest = $2,
			last_error_stage = 'judge', last_error_code = 'invalid'
		WHERE id = $1
	`, dialogueTask1, hash)
	expectViolation(t, ctx, pool, `
		UPDATE tasks SET status = 'dead_letter', attempts = 1, next_attempt_at = NULL,
			terminal_at = transaction_timestamp(), terminal_digest = $2,
			last_error_stage = 'dialogue', last_error_code = 'exhausted'
		WHERE id = $1
	`, dialogueTask1, hash)
	expectViolation(t, ctx, pool, `
		UPDATE tasks SET status = 'done', attempts = 1, next_attempt_at = NULL,
			terminal_at = transaction_timestamp(), terminal_digest = $2
		WHERE id = $1
	`, dialogueTask1, badHash)
	expectViolation(t, ctx, pool, `
		INSERT INTO tasks (id, kind, run_id, run_item_id, status, max_attempts, next_attempt_at)
		VALUES ($1, 'dialogue', $2, $3, 'pending', 3, transaction_timestamp())
	`, ids.next(), run1, item1)
	expectViolation(t, ctx, pool, `
		INSERT INTO tasks (id, kind, run_id, run_item_id, status, max_attempts, next_attempt_at)
		VALUES ($1, 'dialogue', $2, $3, 'pending', 3, transaction_timestamp())
	`, ids.next(), run2, item1)
	expectViolation(t, ctx, pool, `
		INSERT INTO tasks (id, kind, run_id, run_item_id, dialogue_id, status, max_attempts, next_attempt_at)
		VALUES ($1, 'judge', $2, $3, NULL, 'pending', 3, transaction_timestamp())
	`, ids.next(), run1, item1)

	failedItem, failedTask := assertValidTaskShapes(t, ctx, pool, ids, run2)
	assertSafeFailureRejected(t, ctx, pool, "run_items", "id", failedItem, "failure_stage", "failure_code")
	assertSafeFailureRejected(t, ctx, pool, "tasks", "id", failedTask, "last_error_stage", "last_error_code")

	assertDialogueConstraints(t, ctx, pool, ids, run1, run2, item1, item2, dialogueTask1, dialogueTask2)
}

func assertValidTaskShapes(t *testing.T, ctx context.Context, pool *pgxpool.Pool, ids *idSource, runID string) (string, string) {
	t.Helper()

	hash := bytes32('t')
	var failedItem string
	var failedTask string
	statuses := []string{"failed", "dead_letter", "leased"}
	for offset, status := range statuses {
		itemID := ids.next()
		taskID := ids.next()
		insertPendingItem(t, ctx, pool, itemID, runID, int64(offset+1), int64(offset+1))
		insertPendingTask(t, ctx, pool, taskID, "dialogue", runID, itemID, "")

		switch status {
		case "failed":
			failedItem = itemID
			failedTask = taskID
			_, err := pool.Exec(ctx, `
				UPDATE tasks SET status = 'failed', attempts = 1, lease_token = 1,
					next_attempt_at = NULL, last_error_stage = 'dialogue', last_error_code = 'invalid',
					terminal_worker = 'worker', terminal_at = transaction_timestamp(), terminal_digest = $2,
					updated_at = transaction_timestamp()
				WHERE id = $1
			`, taskID, hash)
			if err != nil {
				t.Fatalf("set valid failed task shape: %v", err)
			}
			if _, err := pool.Exec(ctx, `
				UPDATE run_items SET status = 'failed', failure_stage = 'dialogue', failure_code = 'invalid',
					completed_at = transaction_timestamp()
				WHERE id = $1
			`, itemID); err != nil {
				t.Fatalf("set valid failed item shape: %v", err)
			}
		case "dead_letter":
			_, err := pool.Exec(ctx, `
				UPDATE tasks SET status = 'dead_letter', attempts = max_attempts, lease_token = 3,
					next_attempt_at = NULL, last_error_stage = 'dialogue', last_error_code = 'exhausted',
					terminal_worker = 'worker', terminal_at = transaction_timestamp(), terminal_digest = $2,
					updated_at = transaction_timestamp()
				WHERE id = $1
			`, taskID, hash)
			if err != nil {
				t.Fatalf("set valid dead-letter task shape: %v", err)
			}
		case "leased":
			_, err := pool.Exec(ctx, `
				UPDATE tasks SET status = 'leased', attempts = 1, lease_token = 1,
					next_attempt_at = NULL, leased_worker = 'worker',
					lease_started_at = transaction_timestamp(),
					lease_expires_at = transaction_timestamp() + interval '2 minutes',
					updated_at = transaction_timestamp()
				WHERE id = $1
			`, taskID)
			if err != nil {
				t.Fatalf("set valid leased task shape: %v", err)
			}
			if _, err := pool.Exec(ctx, `
				UPDATE tasks SET status = 'pending',
					leased_worker = NULL, lease_started_at = NULL, lease_expires_at = NULL,
					next_attempt_at = transaction_timestamp(),
					last_error_stage = 'queue', last_error_code = 'lease_expired',
					updated_at = transaction_timestamp()
				WHERE id = $1
			`, taskID); err != nil {
				t.Fatalf("set valid retry-pending task shape: %v", err)
			}
			status = "pending"
		}

		var got string
		if err := pool.QueryRow(ctx, "SELECT status FROM tasks WHERE id = $1", taskID).Scan(&got); err != nil {
			t.Fatalf("read task state: %v", err)
		}
		if got != status {
			t.Fatalf("task status = %q, want %q", got, status)
		}
	}
	return failedItem, failedTask
}

func assertSafeFailureRejected(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	table string,
	idColumn string,
	id string,
	stageColumn string,
	codeColumn string,
) {
	t.Helper()

	query := fmt.Sprintf("UPDATE %s SET %s = $2, %s = $3 WHERE %s = $1", table, stageColumn, codeColumn, idColumn)
	tests := []struct {
		stage string
		code  string
	}{
		{stage: "transport", code: "invalid"},
		{stage: "dialogue", code: "INVALID"},
		{stage: "dialogue", code: "invalid-code"},
		{stage: "dialogue", code: "line\nbreak"},
		{stage: "dialogue", code: "control\x01"},
		{stage: "dialogue", code: "inválid"},
		{stage: "dialogue", code: strings.Repeat("a", 65)},
	}
	for _, test := range tests {
		expectViolation(t, ctx, pool, query, id, test.stage, test.code)
	}
}

func assertDialogueConstraints(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	ids *idSource,
	run1 string,
	run2 string,
	item1 string,
	item2 string,
	dialogueTask1 string,
	dialogueTask2 string,
) {
	t.Helper()

	hash := bytes32('d')
	badHash := []byte("short")
	dialogueInsert := `
		INSERT INTO dialogues (
			id, run_id, run_item_id, dialogue_task_id, successful_attempt,
			transcript_version, transcript, transcript_digest, stop_reason,
			completed_turn_pairs, completed_at
		) VALUES ($1, $2, $3, $4, $5, 'transcript-v1', $6, $7, $8, $9, transaction_timestamp())
	`

	expectViolation(t, ctx, pool, dialogueInsert, ids.next(), run1, item1, dialogueTask1, 0, []byte(`{"pairs":[]}`), hash, "turn_cap", 1)
	expectViolation(t, ctx, pool, dialogueInsert, ids.next(), run1, item1, dialogueTask1, 1, nil, hash, "turn_cap", 1)
	expectViolation(t, ctx, pool, dialogueInsert, ids.next(), run1, item1, dialogueTask1, 1, []byte(`[]`), hash, "turn_cap", 1)
	expectViolation(t, ctx, pool, dialogueInsert, ids.next(), run1, item1, dialogueTask1, 1, []byte(`{"pairs":[]}`), badHash, "turn_cap", 1)
	expectViolation(t, ctx, pool, dialogueInsert, ids.next(), run1, item1, dialogueTask1, 1, []byte(`{"pairs":[]}`), hash, "", 1)
	expectViolation(t, ctx, pool, dialogueInsert, ids.next(), run1, item1, dialogueTask1, 1, []byte(`{"pairs":[]}`), hash, "turn_cap", 0)
	expectViolation(t, ctx, pool, dialogueInsert, ids.next(), run1, item1, dialogueTask2, 1, []byte(`{"pairs":[]}`), hash, "turn_cap", 1)
	expectViolation(t, ctx, pool, dialogueInsert, ids.next(), run1, item1, dialogueTask1, 1, []byte(`{"pairs":[]}`), hash, "turn_cap", 1)

	completeTask(t, ctx, pool, dialogueTask1, hash)
	if _, err := pool.Exec(ctx, `
		UPDATE run_items
		SET status = 'dialogue_done', dialogue_completed_at = transaction_timestamp()
		WHERE id = $1
	`, item1); err != nil {
		t.Fatalf("mark item dialogue done: %v", err)
	}
	expectViolation(t, ctx, pool, dialogueInsert, ids.next(), run1, item1, dialogueTask1, 1, []byte(`{"pairs":[]}`), bytes32('x'), "turn_cap", 1)

	dialogue1 := ids.next()
	if _, err := pool.Exec(ctx, dialogueInsert, dialogue1, run1, item1, dialogueTask1, 1, []byte(`{"pairs":[{"turn":1}]}`), hash, "turn_cap", 1); err != nil {
		t.Fatalf("insert valid dialogue: %v", err)
	}
	expectViolation(t, ctx, pool, dialogueInsert, ids.next(), run1, item1, dialogueTask1, 1, []byte(`{"pairs":[]}`), hash, "turn_cap", 1)

	judgeTask := ids.next()
	insertPendingTask(t, ctx, pool, judgeTask, "judge", run1, item1, dialogue1)
	expectViolation(t, ctx, pool, `
		INSERT INTO tasks (id, kind, run_id, run_item_id, dialogue_id, status, max_attempts, next_attempt_at)
		VALUES ($1, 'judge', $2, $3, $4, 'pending', 3, transaction_timestamp())
	`, ids.next(), run2, item2, dialogue1)

	completeTask(t, ctx, pool, judgeTask, hash)
	if _, err := pool.Exec(ctx, `
		UPDATE run_items
		SET status = 'scored', completed_at = transaction_timestamp()
		WHERE id = $1
	`, item1); err != nil {
		t.Fatalf("mark item scored: %v", err)
	}

	evaluationInsert := `
		INSERT INTO evaluations (
			id, run_id, run_item_id, judge_task_id, dialogue_id,
			response_version, validated_response, response_digest,
			verdict, score_basis_points, completed_at
		) VALUES ($1, $2, $3, $4, $5, 'judge-v1', $6, $7, $8, $9, transaction_timestamp())
	`
	expectViolation(t, ctx, pool, evaluationInsert, ids.next(), run1, item1, judgeTask, dialogue1, nil, hash, "fail", 0)
	expectViolation(t, ctx, pool, evaluationInsert, ids.next(), run1, item1, judgeTask, dialogue1, []byte(`[]`), hash, "fail", 0)
	expectViolation(t, ctx, pool, evaluationInsert, ids.next(), run1, item1, judgeTask, dialogue1, []byte(`{"valid":true}`), badHash, "fail", 0)
	expectViolation(t, ctx, pool, evaluationInsert, ids.next(), run1, item1, judgeTask, dialogue1, []byte(`{"valid":true}`), hash, "unknown", 0)
	expectViolation(t, ctx, pool, evaluationInsert, ids.next(), run1, item1, judgeTask, dialogue1, []byte(`{"valid":true}`), hash, "pass", 0)
	expectViolation(t, ctx, pool, evaluationInsert, ids.next(), run1, item1, judgeTask, dialogue1, []byte(`{"valid":true}`), hash, "fail", 10000)
	expectViolation(t, ctx, pool, evaluationInsert, ids.next(), run2, item2, judgeTask, dialogue1, []byte(`{"valid":true}`), hash, "fail", 0)
	expectViolation(t, ctx, pool, evaluationInsert, ids.next(), run1, item1, judgeTask, dialogue1, []byte(`{"valid":true}`), bytes32('x'), "fail", 0)

	evaluation1 := ids.next()
	if _, err := pool.Exec(ctx, evaluationInsert, evaluation1, run1, item1, judgeTask, dialogue1, []byte(`{"valid":true}`), hash, "fail", 0); err != nil {
		t.Fatalf("insert valid business-fail evaluation: %v", err)
	}
	var taskStatus string
	if err := pool.QueryRow(ctx, "SELECT status FROM tasks WHERE id = $1", judgeTask).Scan(&taskStatus); err != nil {
		t.Fatalf("read business-fail judge task: %v", err)
	}
	if taskStatus != "done" {
		t.Fatalf("business-fail judge task status = %q, want done", taskStatus)
	}
	expectViolation(t, ctx, pool, evaluationInsert, ids.next(), run1, item1, judgeTask, dialogue1, []byte(`{"valid":true}`), hash, "fail", 0)

	assertResultConstraints(t, ctx, pool, ids, run1, run2)
	assertCascadeDelete(t, ctx, pool, run1)
}

func assertResultConstraints(t *testing.T, ctx context.Context, pool *pgxpool.Pool, ids *idSource, run1 string, run2 string) {
	t.Helper()

	hash := bytes32('r')
	badHash := []byte("short")
	resultInsert := `
		INSERT INTO run_results (run_id, terminal_status, summary_version, summary, digest)
		VALUES ($1, $2, 'result-v1', $3, $4)
	`

	expectViolation(t, ctx, pool, resultInsert, run1, "running", []byte(`{"status":"running"}`), hash)
	expectViolation(t, ctx, pool, resultInsert, run1, "completed", nil, hash)
	expectViolation(t, ctx, pool, resultInsert, run1, "completed", []byte(`[]`), hash)
	expectViolation(t, ctx, pool, resultInsert, run1, "completed", []byte(`{"status":"completed"}`), badHash)
	expectViolation(t, ctx, pool, resultInsert, ids.next(), "completed", []byte(`{"status":"completed"}`), hash)

	if _, err := pool.Exec(ctx, `
		UPDATE runs
		SET status = 'aggregating', finalization_attempts = 1, finalization_token = 1
		WHERE id = $1
	`, run1); err != nil {
		t.Fatalf("begin run finalization: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE runs
		SET status = 'completed', completed_at = transaction_timestamp(),
			next_finalization_at = NULL, final_digest = $2
		WHERE id = $1
	`, run1, hash); err != nil {
		t.Fatalf("mark run completed: %v", err)
	}
	expectViolation(t, ctx, pool, resultInsert, run1, "completed", []byte(`{"status":"completed"}`), bytes32('x'))
	if _, err := pool.Exec(ctx, resultInsert, run1, "completed", []byte(`{"status":"completed"}`), hash); err != nil {
		t.Fatalf("insert valid result: %v", err)
	}
	expectViolation(t, ctx, pool, resultInsert, run1, "completed", []byte(`{"status":"completed"}`), hash)
	expectViolation(t, ctx, pool, resultInsert, run2, "failed", []byte(`{"status":"failed"}`), hash)
}

func assertCascadeDelete(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID string) {
	t.Helper()

	if _, err := pool.Exec(ctx, "DELETE FROM runs WHERE id = $1", runID); err != nil {
		t.Fatalf("delete run graph: %v", err)
	}
	for _, table := range []string{"run_items", "tasks", "dialogues", "evaluations", "run_results"} {
		var count int
		query := fmt.Sprintf("SELECT count(*) FROM %s WHERE run_id = $1", table)
		if err := pool.QueryRow(ctx, query, runID).Scan(&count); err != nil {
			t.Fatalf("count %s after run deletion: %v", table, err)
		}
		if count != 0 {
			t.Fatalf("%s rows after run deletion = %d, want 0", table, count)
		}
	}
}

func assertTransactionRollback(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()

	runID := "00000000-0000-0000-0000-999999999990"
	itemID := "00000000-0000-0000-0000-999999999991"
	taskID := "00000000-0000-0000-0000-999999999992"
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin rollback transaction: %v", err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO runs (
			id, status, idempotency_key, request_hash, profile_key, profile_version,
			profile_snapshot, seed_root, manifest_hash, next_finalization_at
		) VALUES ($1, 'running', 'rollback-proof', $2, 'profile', 'v1', '{"scenario":{}}', $2, $2, transaction_timestamp())
	`, runID, bytes32('b')); err != nil {
		t.Fatalf("insert rollback run: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO run_items (id, run_id, ordinal, sample_index, item_seed, status)
		VALUES ($1, $2, 0, 0, $3, 'pending')
	`, itemID, runID, bytes32('i')); err != nil {
		t.Fatalf("insert rollback item: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO tasks (id, kind, run_id, run_item_id, status, max_attempts, next_attempt_at)
		VALUES ($1, 'dialogue', $2, $3, 'pending', 3, transaction_timestamp())
	`, taskID, runID, itemID); err != nil {
		t.Fatalf("insert rollback task: %v", err)
	}

	_, violationErr := tx.Exec(ctx, `
		INSERT INTO run_items (id, run_id, ordinal, sample_index, item_seed, status)
		VALUES ('00000000-0000-0000-0000-999999999993', $1, 0, 1, $2, 'pending')
	`, runID, bytes32('i'))
	var pgErr *pgconn.PgError
	if !errors.As(violationErr, &pgErr) || !strings.HasPrefix(pgErr.Code, "23") {
		t.Fatalf("forced rollback error = %v, want PostgreSQL integrity violation", violationErr)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("roll back graph transaction: %v", err)
	}

	tables := []string{"runs", "run_items", "tasks", "dialogues", "evaluations", "run_results"}
	for _, table := range tables {
		column := "run_id"
		if table == "runs" {
			column = "id"
		}
		var count int
		query := fmt.Sprintf("SELECT count(*) FROM %s WHERE %s = $1", table, column)
		if err := pool.QueryRow(ctx, query, runID).Scan(&count); err != nil {
			t.Fatalf("count %s after rollback: %v", table, err)
		}
		if count != 0 {
			t.Fatalf("%s rows after rollback = %d, want 0", table, count)
		}
	}
}

func insertRunningRun(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id string, key string) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		INSERT INTO runs (
			id, status, idempotency_key, request_hash, profile_key, profile_version,
			profile_snapshot, seed_root, manifest_hash, next_finalization_at
		) VALUES ($1, 'running', $2, $3, 'profile', 'v1', '{"scenario":{}}', $3, $3, transaction_timestamp())
	`, id, key, bytes32('a')); err != nil {
		t.Fatalf("insert run: %v", err)
	}
}

func insertPendingItem(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id string, runID string, ordinal int64, sampleIndex int64) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		INSERT INTO run_items (id, run_id, ordinal, sample_index, item_seed, status)
		VALUES ($1, $2, $3, $4, $5, 'pending')
	`, id, runID, ordinal, sampleIndex, bytes32('i')); err != nil {
		t.Fatalf("insert item: %v", err)
	}
}

func insertPendingTask(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id string, kind string, runID string, itemID string, dialogueID string) {
	t.Helper()
	var dialogue any
	if dialogueID != "" {
		dialogue = dialogueID
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO tasks (
			id, kind, run_id, run_item_id, dialogue_id, status, max_attempts, next_attempt_at
		) VALUES ($1, $2, $3, $4, $5, 'pending', 3, transaction_timestamp())
	`, id, kind, runID, itemID, dialogue); err != nil {
		t.Fatalf("insert %s task: %v", kind, err)
	}
}

func completeTask(t *testing.T, ctx context.Context, pool *pgxpool.Pool, taskID string, digest []byte) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		UPDATE tasks
		SET status = 'done', attempts = 1, lease_token = 1, next_attempt_at = NULL,
			terminal_worker = 'worker',
			terminal_at = transaction_timestamp(), terminal_digest = $2,
			updated_at = transaction_timestamp()
		WHERE id = $1
	`, taskID, digest); err != nil {
		t.Fatalf("complete task: %v", err)
	}
}

func expectViolation(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	_, err := pool.Exec(ctx, query, args...)
	if err == nil {
		t.Fatalf("statement unexpectedly succeeded: %s", strings.TrimSpace(query))
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || !strings.HasPrefix(pgErr.Code, "23") {
		t.Fatalf("statement error = %v, want PostgreSQL integrity violation", err)
	}
}

func assertPostgreSQL16(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	var versionNumber int
	if err := pool.QueryRow(ctx, "SELECT current_setting('server_version_num')::integer").Scan(&versionNumber); err != nil {
		t.Fatalf("read PostgreSQL version: %v", err)
	}
	if versionNumber < 160000 || versionNumber >= 170000 {
		t.Fatalf("PostgreSQL version number = %d, want major 16", versionNumber)
	}
}

func assertVersionAndReadiness(t *testing.T, ctx context.Context, pool *pgxpool.Pool, wantVersion int64, wantReady bool) {
	t.Helper()
	version, err := pgstore.CurrentVersion(ctx, pool)
	if err != nil {
		t.Fatalf("current migration version: %v", err)
	}
	if version != wantVersion {
		t.Fatalf("migration version = %d, want %d", version, wantVersion)
	}
	ready, err := pgstore.Ready(ctx, pool)
	if err != nil {
		t.Fatalf("schema readiness: %v", err)
	}
	if ready != wantReady {
		t.Fatalf("schema readiness = %t, want %t", ready, wantReady)
	}
}

func assertTableSet(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	rows, err := pool.Query(ctx, `
		SELECT tablename
		FROM pg_catalog.pg_tables
		WHERE schemaname = 'public' AND tablename <> 'goose_db_version'
		ORDER BY tablename
	`)
	if err != nil {
		t.Fatalf("list application tables: %v", err)
	}
	defer rows.Close()

	var got []string
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			t.Fatalf("scan application table: %v", err)
		}
		got = append(got, table)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate application tables: %v", err)
	}
	want := []string{"dialogues", "evaluations", "rate_limits", "run_items", "run_results", "runs", "tasks"}
	if !slices.Equal(got, want) {
		t.Fatalf("application tables = %v, want %v", got, want)
	}
}

func assertApplicationTablesAbsent(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	var count int
	if err := pool.QueryRow(ctx, `
		SELECT count(*)
		FROM pg_catalog.pg_tables
		WHERE schemaname = 'public'
		  AND tablename IN ('runs', 'run_items', 'tasks', 'dialogues', 'evaluations', 'run_results', 'rate_limits')
	`).Scan(&count); err != nil {
		t.Fatalf("count application tables: %v", err)
	}
	if count != 0 {
		t.Fatalf("application tables after down = %d, want 0", count)
	}
}

func bytes32(value byte) []byte {
	return []byte(strings.Repeat(string(value), 32))
}

type idSource struct {
	nextValue int
}

func newIDSource() *idSource {
	return &idSource{nextValue: 1}
}

func (s *idSource) next() string {
	id := fmt.Sprintf("00000000-0000-0000-0000-%012d", s.nextValue)
	s.nextValue++
	return id
}
