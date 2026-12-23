package postgres

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type TaskQueue struct {
	pool *pgxpool.Pool
}

func NewTaskQueue(pool *pgxpool.Pool) *TaskQueue { return &TaskQueue{pool: pool} }

func (q *TaskQueue) Claim(ctx context.Context, request queue.ClaimRequest) (queue.Lease, bool, error) {
	if err := request.Validate(); err != nil {
		return queue.Lease{}, false, err
	}
	var lease queue.Lease
	var dialogueID *uuid.UUID
	var token, waitedMicroseconds int64
	err := q.pool.QueryRow(ctx, `
		WITH clock AS MATERIALIZED (
			SELECT clock_timestamp() AS now
		), candidate AS (
			SELECT id, next_attempt_at AS due_at
			FROM tasks
			WHERE kind = $1
			  AND status = 'pending'
			  AND next_attempt_at <= (SELECT now FROM clock)
			  AND attempts < max_attempts
			ORDER BY next_attempt_at, created_at, id
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE tasks AS task
		SET status = 'leased',
			attempts = task.attempts + 1,
			lease_token = task.lease_token + 1,
			leased_worker = $2,
			lease_started_at = clock.now,
			lease_expires_at = clock.now + ($3 * interval '1 microsecond'),
			next_attempt_at = NULL,
			updated_at = clock.now
		FROM candidate, clock
		WHERE task.id = candidate.id
		RETURNING task.id, task.run_id, task.run_item_id, task.dialogue_id,
			task.kind, task.attempts, task.lease_token, task.lease_started_at,
			task.lease_expires_at,
			(extract(epoch FROM clock.now - candidate.due_at) * 1000000)::bigint
	`, request.Kind, request.WorkerID, request.LeaseDuration.Microseconds()).Scan(
		&lease.TaskID, &lease.RunID, &lease.RunItemID, &dialogueID, &lease.Kind,
		&lease.Attempt, &token, &lease.StartedAt, &lease.ExpiresAt, &waitedMicroseconds,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return queue.Lease{}, false, nil
	}
	if err != nil || token <= 0 {
		return queue.Lease{}, false, storageFailure(queue.ErrStorage, err)
	}
	lease.DialogueID = dialogueID
	lease.WorkerID = request.WorkerID
	lease.Token = uint64(token)
	lease.Waited = time.Duration(waitedMicroseconds) * time.Microsecond
	return lease, true, nil
}

func (q *TaskQueue) Heartbeat(ctx context.Context, request queue.HeartbeatRequest) (time.Time, error) {
	if err := request.Validate(); err != nil {
		return time.Time{}, err
	}
	var expiresAt time.Time
	err := q.pool.QueryRow(ctx, `
		WITH clock AS MATERIALIZED (
			SELECT clock_timestamp() AS now
		)
		UPDATE tasks
		SET lease_expires_at = clock.now + ($3 * interval '1 microsecond'), updated_at = clock.now
		FROM clock
		WHERE id = $1
		  AND status = 'leased'
		  AND leased_worker = $2
		  AND lease_token = $4
		  AND lease_expires_at > clock.now
		  AND clock.now + ($3 * interval '1 microsecond') > lease_expires_at
		RETURNING lease_expires_at
	`, request.Lease.TaskID, request.Lease.WorkerID, request.LeaseDuration.Microseconds(), int64(request.Lease.Token)).Scan(&expiresAt)
	if err == nil {
		return expiresAt, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, storageFailure(queue.ErrStorage, err)
	}
	return time.Time{}, q.classifyHeartbeat(ctx, request)
}

func (q *TaskQueue) classifyHeartbeat(ctx context.Context, request queue.HeartbeatRequest) error {
	var status string
	var worker *string
	var token int64
	var active bool
	err := q.pool.QueryRow(ctx, `
		SELECT status, leased_worker, lease_token,
			COALESCE(lease_expires_at > clock_timestamp(), false)
		FROM tasks WHERE id = $1
	`, request.Lease.TaskID).Scan(&status, &worker, &token, &active)
	if errors.Is(err, pgx.ErrNoRows) {
		return queue.ErrLeaseLost
	}
	if err != nil {
		return storageFailure(queue.ErrStorage, err)
	}
	if status == "leased" && worker != nil && *worker == request.Lease.WorkerID && token == int64(request.Lease.Token) && active {
		return queue.ErrInvalidLeaseInterval
	}
	return queue.ErrLeaseLost
}

func (q *TaskQueue) Terminal(ctx context.Context, tx pgx.Tx, request queue.TerminalRequest) (queue.TerminalResult, error) {
	if tx == nil {
		return "", queue.ErrInvalidRequest
	}
	if err := request.Validate(); err != nil {
		return "", err
	}
	var stage any
	var code any
	if request.Outcome.Failure != nil {
		stage = request.Outcome.Failure.Stage()
		code = request.Outcome.Failure.Code()
	}
	var taskID uuid.UUID
	err := tx.QueryRow(ctx, `
		WITH clock AS MATERIALIZED (
			SELECT clock_timestamp() AS now
		)
		UPDATE tasks
		SET status = $3,
			leased_worker = NULL,
			lease_started_at = NULL,
			lease_expires_at = NULL,
			terminal_worker = $2,
			next_attempt_at = NULL,
			last_error_stage = $5,
			last_error_code = $6,
			terminal_at = clock.now,
			terminal_digest = $4,
			updated_at = clock.now
		FROM clock
		WHERE id = $1
		  AND status = 'leased'
		  AND leased_worker = $2
		  AND lease_token = $7
		  AND lease_expires_at > clock.now
		RETURNING id
	`, request.Lease.TaskID, request.Lease.WorkerID, request.Outcome.Status,
		request.Outcome.Digest[:], stage, code, int64(request.Lease.Token)).Scan(&taskID)
	if err == nil {
		return queue.TerminalApplied, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", storageFailure(queue.ErrStorage, err)
	}
	return q.classifyTerminal(ctx, tx, request)
}

func (q *TaskQueue) classifyTerminal(ctx context.Context, tx pgx.Tx, request queue.TerminalRequest) (queue.TerminalResult, error) {
	var status string
	var token int64
	var terminalWorker *string
	var digest []byte
	var stage *string
	var code *string
	err := tx.QueryRow(ctx, `
		SELECT status, lease_token, terminal_worker, terminal_digest,
			last_error_stage, last_error_code
		FROM tasks WHERE id = $1
	`, request.Lease.TaskID).Scan(&status, &token, &terminalWorker, &digest, &stage, &code)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", queue.ErrLeaseLost
	}
	if err != nil {
		return "", storageFailure(queue.ErrStorage, err)
	}
	if token != int64(request.Lease.Token) || terminalWorker == nil || *terminalWorker != request.Lease.WorkerID {
		return "", queue.ErrLeaseLost
	}
	if status != string(domain.TaskDone) && status != string(domain.TaskFailed) {
		return "", queue.ErrLeaseLost
	}
	if status == string(request.Outcome.Status) && bytes.Equal(digest, request.Outcome.Digest[:]) && sameFailure(request.Outcome.Failure, stage, code) {
		return queue.TerminalAlreadyApplied, nil
	}
	return "", &queue.TerminalConflictError{}
}

func sameFailure(want *domain.SafeFailure, stage *string, code *string) bool {
	if want == nil {
		return stage == nil && code == nil
	}
	return stage != nil && code != nil && *stage == string(want.Stage()) && *code == string(want.Code())
}
