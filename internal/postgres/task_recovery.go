package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type TaskRecovery struct {
	pool   *pgxpool.Pool
	policy recovery.Policy
	jitter recovery.JitterSource
}

func NewTaskRecovery(pool *pgxpool.Pool, policy recovery.Policy, jitter recovery.JitterSource) (*TaskRecovery, error) {
	if pool == nil || policy.Validate() != nil || jitter == nil {
		return nil, recovery.ErrInvalidPolicy
	}
	return &TaskRecovery{pool: pool, policy: policy, jitter: jitter}, nil
}

func (r *TaskRecovery) ResolveFailure(ctx context.Context, request recovery.FailureRequest) (recovery.Resolution, error) {
	if err := request.Validate(); err != nil {
		return "", err
	}
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return "", storageFailure(recovery.ErrStorage, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	resolution, err := r.ResolveFailureTx(ctx, tx, request)
	if err != nil {
		return "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", storageFailure(recovery.ErrStorage, err)
	}
	return resolution, nil
}

func (r *TaskRecovery) ResolveFailureTx(ctx context.Context, tx pgx.Tx, request recovery.FailureRequest) (recovery.Resolution, error) {
	if tx == nil {
		return "", recovery.ErrInvalidRequest
	}
	if err := request.Validate(); err != nil {
		return "", err
	}
	var status string
	var worker *string
	var token int64
	var expiresAt *time.Time
	var attempts int
	var maxAttempts int
	var itemID uuid.UUID
	err := tx.QueryRow(ctx, `
		SELECT status, leased_worker, lease_token, lease_expires_at,
			attempts, max_attempts, run_item_id
		FROM tasks
		WHERE id = $1
		FOR UPDATE
	`, request.Lease.TaskID).Scan(&status, &worker, &token, &expiresAt, &attempts, &maxAttempts, &itemID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", queue.ErrLeaseLost
	}
	if err != nil {
		return "", storageFailure(recovery.ErrStorage, err)
	}
	var databaseNow time.Time
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&databaseNow); err != nil {
		return "", storageFailure(recovery.ErrStorage, err)
	}
	if status != string(domain.TaskLeased) || worker == nil || *worker != request.Lease.WorkerID ||
		token != int64(request.Lease.Token) || expiresAt == nil || !expiresAt.After(databaseNow) {
		return "", queue.ErrLeaseLost
	}

	safe := request.Failure.SafeFailure()
	if request.Failure.Retryability() == recovery.Retryable && attempts < maxAttempts {
		command, err := tx.Exec(ctx, `
			UPDATE tasks
			SET status = 'pending', leased_worker = NULL, lease_started_at = NULL,
				lease_expires_at = NULL, next_attempt_at = $4,
				last_error_stage = $5, last_error_code = $6, updated_at = $3
			WHERE id = $1 AND status = 'leased' AND leased_worker = $2 AND lease_token = $7
		`, request.Lease.TaskID, request.Lease.WorkerID, databaseNow, databaseNow.Add(request.RetryAfter),
			safe.Stage(), safe.Code(), int64(request.Lease.Token))
		if err != nil || command.RowsAffected() != 1 {
			return "", storageFailure(recovery.ErrStorage, err)
		}
		return recovery.ResolutionRequeued, nil
	}

	terminalStatus := domain.TaskFailed
	resolution := recovery.ResolutionFailed
	if request.Failure.Retryability() == recovery.Retryable {
		terminalStatus = domain.TaskDeadLetter
		resolution = recovery.ResolutionDeadLetter
	}
	digest, err := recovery.FailureDigest(terminalStatus, safe)
	if err != nil {
		return "", err
	}
	command, err := tx.Exec(ctx, `
		UPDATE tasks
		SET status = $4, leased_worker = NULL, lease_started_at = NULL,
			lease_expires_at = NULL, terminal_worker = $2, next_attempt_at = NULL,
			last_error_stage = $5, last_error_code = $6,
			terminal_at = $3, terminal_digest = $7, updated_at = $3
		WHERE id = $1 AND status = 'leased' AND leased_worker = $2 AND lease_token = $8
	`, request.Lease.TaskID, request.Lease.WorkerID, databaseNow, terminalStatus,
		safe.Stage(), safe.Code(), digest[:], int64(request.Lease.Token))
	if err != nil || command.RowsAffected() != 1 {
		return "", storageFailure(recovery.ErrStorage, err)
	}
	if err := failItem(ctx, tx, itemID, databaseNow, safe); err != nil {
		return "", err
	}
	return resolution, nil
}

func (r *TaskRecovery) ReapExpired(ctx context.Context) (recovery.ReapSummary, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return recovery.ReapSummary{}, storageFailure(recovery.ErrStorage, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var databaseNow time.Time
	if err := tx.QueryRow(ctx, "SELECT transaction_timestamp()").Scan(&databaseNow); err != nil {
		return recovery.ReapSummary{}, storageFailure(recovery.ErrStorage, err)
	}
	type expiredTask struct {
		id          uuid.UUID
		kind        queue.Kind
		itemID      uuid.UUID
		worker      string
		token       int64
		attempts    int
		maxAttempts int
	}
	rows, err := tx.Query(ctx, `
		SELECT id, kind, run_item_id, leased_worker, lease_token, attempts, max_attempts
		FROM tasks
		WHERE status = 'leased' AND lease_expires_at <= $1
		ORDER BY lease_expires_at, id
		FOR UPDATE SKIP LOCKED
		LIMIT $2
	`, databaseNow.Add(-r.policy.ReclaimGrace), r.policy.ReaperBatch)
	if err != nil {
		return recovery.ReapSummary{}, storageFailure(recovery.ErrStorage, err)
	}
	var tasks []expiredTask
	for rows.Next() {
		var task expiredTask
		if err := rows.Scan(&task.id, &task.kind, &task.itemID, &task.worker, &task.token, &task.attempts, &task.maxAttempts); err != nil {
			rows.Close()
			return recovery.ReapSummary{}, storageFailure(recovery.ErrStorage, err)
		}
		tasks = append(tasks, task)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return recovery.ReapSummary{}, storageFailure(recovery.ErrStorage, err)
	}
	rows.Close()

	safe, err := domain.NewSafeFailure(domain.FailureStageQueue, "lease_expired")
	if err != nil {
		return recovery.ReapSummary{}, storageFailure(recovery.ErrStorage, err)
	}
	var summary recovery.ReapSummary
	for _, task := range tasks {
		if task.attempts < task.maxAttempts {
			delay, err := r.policy.RetryDelay(task.kind, task.attempts, r.jitter)
			if err != nil {
				return recovery.ReapSummary{}, storageFailure(recovery.ErrStorage, err)
			}
			command, err := tx.Exec(ctx, `
				UPDATE tasks
				SET status = 'pending', leased_worker = NULL, lease_started_at = NULL,
					lease_expires_at = NULL, next_attempt_at = $4,
					last_error_stage = $5, last_error_code = $6, updated_at = $3
				WHERE id = $1 AND status = 'leased' AND leased_worker = $2 AND lease_token = $7
			`, task.id, task.worker, databaseNow, databaseNow.Add(delay), safe.Stage(), safe.Code(), task.token)
			if err != nil || command.RowsAffected() != 1 {
				return recovery.ReapSummary{}, storageFailure(recovery.ErrStorage, err)
			}
			summary.Requeued++
			continue
		}
		digest, err := recovery.FailureDigest(domain.TaskDeadLetter, safe)
		if err != nil {
			return recovery.ReapSummary{}, storageFailure(recovery.ErrStorage, err)
		}
		command, err := tx.Exec(ctx, `
			UPDATE tasks
			SET status = 'dead_letter', leased_worker = NULL, lease_started_at = NULL,
				lease_expires_at = NULL, terminal_worker = $2, next_attempt_at = NULL,
				last_error_stage = $4, last_error_code = $5,
				terminal_at = $3, terminal_digest = $6, updated_at = $3
			WHERE id = $1 AND status = 'leased' AND leased_worker = $2 AND lease_token = $7
		`, task.id, task.worker, databaseNow, safe.Stage(), safe.Code(), digest[:], task.token)
		if err != nil || command.RowsAffected() != 1 {
			return recovery.ReapSummary{}, storageFailure(recovery.ErrStorage, err)
		}
		if err := failItem(ctx, tx, task.itemID, databaseNow, safe); err != nil {
			return recovery.ReapSummary{}, err
		}
		summary.DeadLetter++
	}
	if err := tx.Commit(ctx); err != nil {
		return recovery.ReapSummary{}, storageFailure(recovery.ErrStorage, err)
	}
	return summary, nil
}

func failItem(ctx context.Context, tx pgx.Tx, itemID uuid.UUID, now time.Time, failure domain.SafeFailure) error {
	command, err := tx.Exec(ctx, `
		UPDATE run_items
		SET status = 'failed', failure_stage = $2, failure_code = $3, completed_at = $4
		WHERE id = $1 AND status IN ('pending', 'dialogue_done')
	`, itemID, failure.Stage(), failure.Code(), now)
	if err != nil || command.RowsAffected() != 1 {
		return storageFailure(recovery.ErrStorage, err)
	}
	return nil
}
