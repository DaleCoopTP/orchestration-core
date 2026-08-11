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
	expiresAt := request.Now.Add(request.LeaseDuration)
	var lease queue.Lease
	var dialogueID *uuid.UUID
	var token int64
	err := q.pool.QueryRow(ctx, `
		WITH candidate AS (
			SELECT id
			FROM tasks
			WHERE kind = $1
			  AND status = 'pending'
			  AND next_attempt_at <= $2
			  AND attempts < max_attempts
			ORDER BY next_attempt_at, created_at, id
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE tasks AS task
		SET status = 'leased',
			attempts = task.attempts + 1,
			lease_token = task.lease_token + 1,
			leased_worker = $3,
			lease_started_at = $2,
			lease_expires_at = $4,
			next_attempt_at = NULL,
			updated_at = $2
		FROM candidate
		WHERE task.id = candidate.id
		RETURNING task.id, task.run_id, task.run_item_id, task.dialogue_id,
			task.kind, task.attempts, task.lease_token, task.lease_started_at,
			task.lease_expires_at
	`, request.Kind, request.Now, request.WorkerID, expiresAt).Scan(
		&lease.TaskID, &lease.RunID, &lease.RunItemID, &dialogueID, &lease.Kind,
		&lease.Attempt, &token, &lease.StartedAt, &lease.ExpiresAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return queue.Lease{}, false, nil
	}
	if err != nil || token <= 0 {
		return queue.Lease{}, false, queue.ErrStorage
	}
	lease.DialogueID = dialogueID
	lease.WorkerID = request.WorkerID
	lease.Token = uint64(token)
	return lease, true, nil
}

func (q *TaskQueue) Heartbeat(ctx context.Context, request queue.HeartbeatRequest) (time.Time, error) {
	if err := request.Validate(); err != nil {
		return time.Time{}, err
	}
	newExpiry := request.Now.Add(request.LeaseDuration)
	var expiresAt time.Time
	err := q.pool.QueryRow(ctx, `
		UPDATE tasks
		SET lease_expires_at = $4, updated_at = $3
		WHERE id = $1
		  AND status = 'leased'
		  AND leased_worker = $2
		  AND lease_token = $5
		  AND lease_expires_at > $3
		  AND $4 > lease_expires_at
		RETURNING lease_expires_at
	`, request.Lease.TaskID, request.Lease.WorkerID, request.Now, newExpiry, int64(request.Lease.Token)).Scan(&expiresAt)
	if err == nil {
		return expiresAt, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, queue.ErrStorage
	}
	return time.Time{}, q.classifyHeartbeat(ctx, request, newExpiry)
}

func (q *TaskQueue) classifyHeartbeat(ctx context.Context, request queue.HeartbeatRequest, newExpiry time.Time) error {
	var status string
	var worker *string
	var token int64
	var expiry *time.Time
	err := q.pool.QueryRow(ctx, `
		SELECT status, leased_worker, lease_token, lease_expires_at
		FROM tasks WHERE id = $1
	`, request.Lease.TaskID).Scan(&status, &worker, &token, &expiry)
	if errors.Is(err, pgx.ErrNoRows) {
		return queue.ErrLeaseLost
	}
	if err != nil {
		return queue.ErrStorage
	}
	if status == "leased" && worker != nil && *worker == request.Lease.WorkerID && token == int64(request.Lease.Token) && expiry != nil && expiry.After(request.Now) && !newExpiry.After(*expiry) {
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
		UPDATE tasks
		SET status = $4,
			leased_worker = NULL,
			lease_started_at = NULL,
			lease_expires_at = NULL,
			terminal_worker = $2,
			next_attempt_at = NULL,
			last_error_stage = $6,
			last_error_code = $7,
			terminal_at = $3,
			terminal_digest = $5,
			updated_at = $3
		WHERE id = $1
		  AND status = 'leased'
		  AND leased_worker = $2
		  AND lease_token = $8
		  AND lease_expires_at > $3
		RETURNING id
	`, request.Lease.TaskID, request.Lease.WorkerID, request.Now, request.Outcome.Status,
		request.Outcome.Digest[:], stage, code, int64(request.Lease.Token)).Scan(&taskID)
	if err == nil {
		return queue.TerminalApplied, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", queue.ErrStorage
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
		return "", queue.ErrStorage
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
