package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"

	appfinal "github.com/DaleCoopTP/orchestration-core/internal/application/finalization"
	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const finalizationReplayTimeout = 2 * time.Second

type FinalizationStore struct{ pool *pgxpool.Pool }

func NewFinalizationStore(pool *pgxpool.Pool) *FinalizationStore {
	return &FinalizationStore{pool: pool}
}

// finishedRun matches running runs whose every task and item is terminal.
const finishedRun = `
				(run.status = 'running'
				 AND run.finalization_attempts < run.max_finalization_attempts
				 AND NOT EXISTS (SELECT 1 FROM tasks task WHERE task.run_id = run.id AND task.status NOT IN ('done','failed','dead_letter'))
				 AND NOT EXISTS (SELECT 1 FROM run_items item WHERE item.run_id = run.id AND item.status NOT IN ('scored','failed'))
				 AND NOT EXISTS (
					SELECT 1 FROM run_items item
					WHERE item.run_id = run.id AND item.status = 'scored' AND NOT (
						EXISTS (SELECT 1 FROM tasks task WHERE task.run_id = run.id AND task.run_item_id = item.id AND task.kind = 'dialogue' AND task.status = 'done')
						AND EXISTS (SELECT 1 FROM tasks task WHERE task.run_id = run.id AND task.run_item_id = item.id AND task.kind = 'judge' AND task.status = 'done')
						AND EXISTS (SELECT 1 FROM dialogues dialogue WHERE dialogue.run_id = run.id AND dialogue.run_item_id = item.id)
						AND EXISTS (SELECT 1 FROM evaluations evaluation WHERE evaluation.run_id = run.id AND evaluation.run_item_id = item.id)
					)
				 )
				)`

const acquireRunPrefix = `
		WITH candidate AS (
			SELECT run.id, (
				run.status='aggregating' AND run.finalization_worker=$1
				AND run.finalization_lease_expires_at>clock_timestamp()
			) AS resume_current, (
				run.status='aggregating' AND run.finalization_attempts=run.max_finalization_attempts
				AND (run.finalization_worker IS NULL OR run.finalization_lease_expires_at<=clock_timestamp())
			) AS exhaustion_recovery
			FROM runs run
`

const acquireRunSuffix = `
			ORDER BY run.next_finalization_at, run.created_at, run.id
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE runs run SET
			status = 'aggregating',
			finalization_attempts = run.finalization_attempts + CASE WHEN candidate.resume_current OR candidate.exhaustion_recovery THEN 0 ELSE 1 END,
			finalization_token = run.finalization_token + CASE WHEN candidate.resume_current OR candidate.exhaustion_recovery THEN 0 ELSE 1 END,
			finalization_recovery_token = run.finalization_recovery_token + CASE WHEN candidate.exhaustion_recovery THEN 1 ELSE 0 END,
			finalization_worker = $1,
			finalization_lease_expires_at = CASE WHEN candidate.resume_current THEN run.finalization_lease_expires_at ELSE clock_timestamp() + ($2 * interval '1 microsecond') END,
			next_finalization_at = clock_timestamp() + ($3 * interval '1 microsecond')
		FROM candidate WHERE run.id = candidate.id
		RETURNING run.id, run.finalization_worker, run.finalization_token,
			run.finalization_attempts, run.finalization_recovery_token, run.finalization_lease_expires_at
	`

const acquireDueRunSQL = acquireRunPrefix + `			WHERE run.next_finalization_at <= clock_timestamp()
			  AND (
				` + finishedRun + ` OR
				(run.status = 'aggregating' AND run.finalization_worker=$1 AND run.finalization_lease_expires_at>clock_timestamp()) OR
				(run.status = 'aggregating' AND run.finalization_attempts < run.max_finalization_attempts
				 AND (run.finalization_worker IS NULL OR run.finalization_lease_expires_at <= clock_timestamp())) OR
				(run.status = 'aggregating' AND run.finalization_attempts = run.max_finalization_attempts
				 AND (run.finalization_worker IS NULL OR run.finalization_lease_expires_at <= clock_timestamp()))
			  )` + acquireRunSuffix

const acquireFinishedRunSQL = acquireRunPrefix + `
			WHERE run.id = $4 AND ` + finishedRun + acquireRunSuffix

func (s *FinalizationStore) Acquire(ctx context.Context, workerID string, policy appfinal.Policy) (appfinal.Lease, bool, error) {
	return s.acquire(ctx, acquireDueRunSQL, workerID, policy)
}

// AcquireRun leases one run for its first finalization attempt, provided all of
// its work is terminal. Retries and abandoned attempts belong to Acquire.
func (s *FinalizationStore) AcquireRun(ctx context.Context, runID uuid.UUID, workerID string, policy appfinal.Policy) (appfinal.Lease, bool, error) {
	if runID == uuid.Nil {
		return appfinal.Lease{}, false, appfinal.ErrInvalidPolicy
	}
	return s.acquire(ctx, acquireFinishedRunSQL, workerID, policy, runID)
}

func (s *FinalizationStore) acquire(ctx context.Context, query, workerID string, policy appfinal.Policy, arguments ...any) (appfinal.Lease, bool, error) {
	if s == nil || s.pool == nil || workerID == "" || policy.Validate() != nil {
		return appfinal.Lease{}, false, appfinal.ErrInvalidPolicy
	}
	parameters := append([]any{workerID, policy.LeaseDuration.Microseconds(), policy.ScannerInterval.Microseconds()}, arguments...)
	var lease appfinal.Lease
	var token, recoveryToken int64
	err := s.pool.QueryRow(ctx, query, parameters...).Scan(&lease.RunID, &lease.WorkerID, &token, &lease.Attempt, &recoveryToken, &lease.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return appfinal.Lease{}, false, nil
	}
	if err != nil || token <= 0 {
		return appfinal.Lease{}, false, storageFailure(appfinal.ErrStorage, err)
	}
	lease.Token = uint64(token)
	if recoveryToken < 0 {
		return appfinal.Lease{}, false, appfinal.ErrStorage
	}
	lease.RecoveryToken = uint64(recoveryToken)
	if lease.Validate() != nil {
		return appfinal.Lease{}, false, appfinal.ErrStorage
	}
	return lease, true, nil
}

func (s *FinalizationStore) LoadSnapshot(ctx context.Context, lease appfinal.Lease) (appfinal.Snapshot, error) {
	if s == nil || s.pool == nil || lease.Validate() != nil {
		return appfinal.Snapshot{}, appfinal.ErrLeaseLost
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return appfinal.Snapshot{}, storageFailure(appfinal.ErrStorage, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var snapshot appfinal.Snapshot
	var token, recoveryToken int64
	var attempt int
	var worker *string
	var expiry *time.Time
	var seed, manifest []byte
	err = tx.QueryRow(ctx, `
		SELECT id,status,profile_key,profile_version,seed_root,manifest_hash,
			finalization_worker,finalization_token,finalization_attempts,finalization_recovery_token,finalization_lease_expires_at
		FROM runs WHERE id=$1
	`, lease.RunID).Scan(&snapshot.RunID, &snapshot.Status, &snapshot.ProfileKey, &snapshot.ProfileVersion, &seed, &manifest, &worker, &token, &attempt, &recoveryToken, &expiry)
	if errors.Is(err, pgx.ErrNoRows) {
		return appfinal.Snapshot{}, appfinal.ErrLeaseLost
	}
	if err != nil {
		return appfinal.Snapshot{}, storageFailure(appfinal.ErrStorage, err)
	}
	var databaseNow time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&databaseNow); err != nil {
		return appfinal.Snapshot{}, storageFailure(appfinal.ErrStorage, err)
	}
	if snapshot.Status != domain.RunAggregating || worker == nil || *worker != lease.WorkerID || token != int64(lease.Token) || attempt != lease.Attempt ||
		recoveryToken != int64(lease.RecoveryToken) || expiry == nil || !expiry.After(databaseNow) || len(seed) != 32 || len(manifest) != 32 {
		return appfinal.Snapshot{}, appfinal.ErrLeaseLost
	}
	copy(snapshot.SeedRoot[:], seed)
	copy(snapshot.ManifestDigest[:], manifest)
	rows, err := tx.Query(ctx, `
		SELECT id,run_id,ordinal,sample_index,item_seed,status,failure_stage,failure_code
		FROM run_items WHERE run_id=$1 ORDER BY ordinal
	`, lease.RunID)
	if err != nil {
		return appfinal.Snapshot{}, storageFailure(appfinal.ErrStorage, err)
	}
	for rows.Next() {
		var item appfinal.Item
		var ordinal, sample int64
		var seedBytes []byte
		var stage, code *string
		if err := rows.Scan(&item.ID, &item.RunID, &ordinal, &sample, &seedBytes, &item.Status, &stage, &code); err != nil {
			rows.Close()
			return appfinal.Snapshot{}, storageFailure(appfinal.ErrStorage, err)
		}
		if ordinal < 0 || sample < 0 || len(seedBytes) != 32 {
			rows.Close()
			return appfinal.Snapshot{}, appfinal.ErrInvalidSnapshot
		}
		item.Ordinal, item.SampleIndex = uint64(ordinal), uint64(sample)
		copy(item.Seed[:], seedBytes)
		item.Failure = finalizationFailure(stage, code)
		snapshot.Items = append(snapshot.Items, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return appfinal.Snapshot{}, storageFailure(appfinal.ErrStorage, err)
	}
	rows.Close()
	if err := loadSnapshotArtifacts(ctx, tx, &snapshot); err != nil {
		return appfinal.Snapshot{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return appfinal.Snapshot{}, storageFailure(appfinal.ErrStorage, err)
	}
	return snapshot, nil
}

// loadSnapshotArtifacts attaches tasks, dialogues and evaluations with one query
// each, so the cost in round trips does not grow with the run.
func loadSnapshotArtifacts(ctx context.Context, tx pgx.Tx, snapshot *appfinal.Snapshot) error {
	items := make(map[uuid.UUID]*appfinal.Item, len(snapshot.Items))
	for index := range snapshot.Items {
		items[snapshot.Items[index].ID] = &snapshot.Items[index]
	}
	tasks, err := collectArtifacts(ctx, tx, `
		SELECT id,kind,run_id,run_item_id,dialogue_id,status,attempts,terminal_digest,last_error_stage,last_error_code
		FROM tasks WHERE run_item_id IN (SELECT id FROM run_items WHERE run_id=$1)
	`, snapshot.RunID, func(row pgx.CollectableRow) (appfinal.Task, error) {
		var task appfinal.Task
		var digest []byte
		var stage, code *string
		if err := row.Scan(&task.ID, &task.Kind, &task.RunID, &task.RunItemID, &task.DialogueID, &task.Status, &task.Attempt, &digest, &stage, &code); err != nil {
			return task, err
		}
		task.Failure = finalizationFailure(stage, code)
		return task, copyDigest(&task.TerminalDigest, digest)
	})
	if err != nil {
		return err
	}
	for index := range tasks {
		task := &tasks[index]
		item := items[task.RunItemID]
		switch {
		case item == nil:
			return appfinal.ErrInvalidSnapshot
		case task.Kind == queue.Dialogue:
			item.DialogueTask = task
		case task.Kind == queue.Judge:
			item.JudgeTask = task
		default:
			return appfinal.ErrInvalidSnapshot
		}
	}
	dialogues, err := collectArtifacts(ctx, tx, `
		SELECT id,run_id,run_item_id,dialogue_task_id,successful_attempt,transcript_digest
		FROM dialogues WHERE run_item_id IN (SELECT id FROM run_items WHERE run_id=$1)
	`, snapshot.RunID, func(row pgx.CollectableRow) (appfinal.Dialogue, error) {
		var dialogue appfinal.Dialogue
		var digest []byte
		if err := row.Scan(&dialogue.ID, &dialogue.RunID, &dialogue.RunItemID, &dialogue.TaskID, &dialogue.SuccessfulAttempt, &digest); err != nil {
			return dialogue, err
		}
		return dialogue, copyDigest(&dialogue.TranscriptDigest, digest)
	})
	if err != nil {
		return err
	}
	for index := range dialogues {
		item := items[dialogues[index].RunItemID]
		if item == nil {
			return appfinal.ErrInvalidSnapshot
		}
		item.Dialogue = &dialogues[index]
	}
	evaluations, err := collectArtifacts(ctx, tx, `
		SELECT id,run_id,run_item_id,judge_task_id,dialogue_id,response_digest,verdict,score_basis_points
		FROM evaluations WHERE run_item_id IN (SELECT id FROM run_items WHERE run_id=$1)
	`, snapshot.RunID, func(row pgx.CollectableRow) (appfinal.Evaluation, error) {
		var evaluation appfinal.Evaluation
		var digest []byte
		if err := row.Scan(&evaluation.ID, &evaluation.RunID, &evaluation.RunItemID, &evaluation.TaskID, &evaluation.DialogueID, &digest, &evaluation.Verdict, &evaluation.ScoreBasisPoints); err != nil {
			return evaluation, err
		}
		return evaluation, copyDigest(&evaluation.ResponseDigest, digest)
	})
	if err != nil {
		return err
	}
	for index := range evaluations {
		item := items[evaluations[index].RunItemID]
		if item == nil {
			return appfinal.ErrInvalidSnapshot
		}
		item.Evaluation = &evaluations[index]
	}
	return nil
}

func collectArtifacts[T any](ctx context.Context, tx pgx.Tx, query string, runID uuid.UUID, scan pgx.RowToFunc[T]) ([]T, error) {
	rows, err := tx.Query(ctx, query, runID)
	if err != nil {
		return nil, storageFailure(appfinal.ErrStorage, err)
	}
	artifacts, err := pgx.CollectRows(rows, scan)
	if errors.Is(err, appfinal.ErrInvalidSnapshot) {
		return nil, appfinal.ErrInvalidSnapshot
	}
	if err != nil {
		return nil, storageFailure(appfinal.ErrStorage, err)
	}
	return artifacts, nil
}

func copyDigest(target *[32]byte, source []byte) error {
	if len(source) != len(target) {
		return appfinal.ErrInvalidSnapshot
	}
	copy(target[:], source)
	return nil
}

func (s *FinalizationStore) CommitResult(ctx context.Context, lease appfinal.Lease, result appfinal.Result) error {
	if s == nil || s.pool == nil || validateFinalizationResult(lease, result) != nil {
		return appfinal.ErrIntegrityConflict
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return storageFailure(appfinal.ErrStorage, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var status domain.RunStatus
	var worker *string
	var token, recoveryToken int64
	var attempt int
	var expiry *time.Time
	err = tx.QueryRow(ctx, `SELECT status,finalization_worker,finalization_token,finalization_attempts,finalization_recovery_token,finalization_lease_expires_at FROM runs WHERE id=$1 FOR UPDATE`, lease.RunID).
		Scan(&status, &worker, &token, &attempt, &recoveryToken, &expiry)
	if errors.Is(err, pgx.ErrNoRows) {
		return appfinal.ErrIntegrityConflict
	}
	if err != nil {
		return storageFailure(appfinal.ErrStorage, err)
	}
	if status.IsTerminal() {
		applied, readErr := s.resultApplied(ctx, tx, result)
		if readErr != nil {
			return storageFailure(appfinal.ErrStorage, readErr)
		}
		if applied {
			return nil
		}
		return appfinal.ErrIntegrityConflict
	}
	var databaseNow time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&databaseNow); err != nil {
		return storageFailure(appfinal.ErrStorage, err)
	}
	if status != domain.RunAggregating || worker == nil || *worker != lease.WorkerID || token != int64(lease.Token) || attempt != lease.Attempt || recoveryToken != int64(lease.RecoveryToken) || expiry == nil || !expiry.After(databaseNow) {
		return appfinal.ErrLeaseLost
	}
	if _, err := tx.Exec(ctx, `INSERT INTO run_results(run_id,terminal_status,summary_version,summary,digest) VALUES($1,$2,$3,$4,$5)`, result.RunID, result.TerminalStatus, result.SummaryVersion, result.Summary, result.Digest[:]); err != nil {
		return classifyFinalizationWrite(err)
	}
	var stage, code any
	if result.Failure != nil {
		stage, code = result.Failure.Stage, result.Failure.Code
	}
	command, err := tx.Exec(ctx, `
		UPDATE runs SET status=$2,finalization_worker=NULL,finalization_lease_expires_at=NULL,
			next_finalization_at=NULL,completed_at=clock_timestamp(),final_digest=$3,failure_stage=$4,failure_code=$5
		WHERE id=$1 AND status='aggregating' AND finalization_worker=$6 AND finalization_token=$7
			AND finalization_attempts=$8 AND finalization_recovery_token=$9 AND finalization_lease_expires_at>clock_timestamp()
	`, result.RunID, result.TerminalStatus, result.Digest[:], stage, code, lease.WorkerID, int64(lease.Token), lease.Attempt, int64(lease.RecoveryToken))
	if err != nil {
		return classifyFinalizationWrite(err)
	}
	if command.RowsAffected() != 1 {
		return appfinal.ErrLeaseLost
	}
	if err := tx.Commit(ctx); err != nil {
		readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizationReplayTimeout)
		defer cancel()
		connection, acquireErr := s.pool.Acquire(readCtx)
		if acquireErr == nil {
			defer connection.Release()
			applied, readErr := s.resultApplied(readCtx, connection, result)
			if readErr == nil && applied {
				return nil
			}
			if readErr == nil {
				conflicting, conflictErr := s.terminalResultExists(readCtx, connection, result.RunID)
				if conflictErr == nil && conflicting {
					return appfinal.ErrIntegrityConflict
				}
			}
		}
		return storageFailure(appfinal.ErrCommitIndeterminate, err)
	}
	return nil
}

func (s *FinalizationStore) terminalResultExists(ctx context.Context, query finalizationRowQuerier, runID uuid.UUID) (bool, error) {
	var exists bool
	err := query.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM runs run LEFT JOIN run_results result ON result.run_id=run.id
			WHERE run.id=$1 AND (run.status IN ('completed','failed') OR result.run_id IS NOT NULL)
		)
	`, runID).Scan(&exists)
	return exists, err
}

func (s *FinalizationStore) ScheduleRetry(ctx context.Context, lease appfinal.Lease, delay time.Duration) error {
	if s == nil || s.pool == nil || lease.Validate() != nil || delay <= 0 {
		return appfinal.ErrInvalidPolicy
	}
	command, err := s.pool.Exec(ctx, `
		UPDATE runs SET finalization_worker=NULL,finalization_lease_expires_at=NULL,
			next_finalization_at=clock_timestamp()+($5*interval '1 microsecond')
		WHERE id=$1 AND status='aggregating' AND finalization_worker=$2 AND finalization_token=$3
			AND finalization_attempts=$4 AND finalization_recovery_token=$6 AND finalization_lease_expires_at>clock_timestamp()
	`, lease.RunID, lease.WorkerID, int64(lease.Token), lease.Attempt, delay.Microseconds(), int64(lease.RecoveryToken))
	if err != nil {
		return storageFailure(appfinal.ErrStorage, err)
	}
	if command.RowsAffected() != 1 {
		return appfinal.ErrLeaseLost
	}
	return nil
}

type finalizationRowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (s *FinalizationStore) resultApplied(ctx context.Context, query finalizationRowQuerier, result appfinal.Result) (bool, error) {
	var status domain.RunStatus
	var runDigest, resultDigest []byte
	var version string
	var equal bool
	err := query.QueryRow(ctx, `
		SELECT run.status,run.final_digest,result.digest,result.summary_version,(result.summary=$2::jsonb)
		FROM runs run JOIN run_results result ON result.run_id=run.id WHERE run.id=$1
	`, result.RunID, result.Summary).Scan(&status, &runDigest, &resultDigest, &version, &equal)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return status == result.TerminalStatus && version == result.SummaryVersion && equal && bytes.Equal(runDigest, result.Digest[:]) && bytes.Equal(resultDigest, result.Digest[:]), nil
}

func validateFinalizationResult(lease appfinal.Lease, result appfinal.Result) error {
	if lease.Validate() != nil || result.RunID != lease.RunID || (result.TerminalStatus != domain.RunCompleted && result.TerminalStatus != domain.RunFailed) ||
		result.SummaryVersion != appfinal.SummarySchemaV1 || len(result.Summary) == 0 || len(result.Summary) > appfinal.MaxSummaryBytes || !json.Valid(result.Summary) {
		return appfinal.ErrIntegrityConflict
	}
	if result.TerminalStatus == domain.RunCompleted && result.Failure != nil {
		return appfinal.ErrIntegrityConflict
	}
	if result.TerminalStatus == domain.RunFailed && (result.Failure == nil || result.Failure.Validate() != nil || result.Failure.Stage != domain.FailureStageFinalization) {
		return appfinal.ErrIntegrityConflict
	}
	if sha256.Sum256(result.Summary) != result.Digest {
		return appfinal.ErrIntegrityConflict
	}
	var summary appfinal.Summary
	if err := json.Unmarshal(result.Summary, &summary); err != nil || summary.Schema != result.SummaryVersion ||
		summary.RunID != result.RunID.String() || summary.TerminalStatus != result.TerminalStatus {
		return appfinal.ErrIntegrityConflict
	}
	return nil
}

func finalizationFailure(stage, code *string) *appfinal.SafeFailure {
	if stage == nil || code == nil {
		return nil
	}
	return &appfinal.SafeFailure{Stage: domain.FailureStage(*stage), Code: domain.FailureCode(*code)}
}

func classifyFinalizationWrite(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && len(pgErr.Code) >= 2 && pgErr.Code[:2] == "23" {
		return appfinal.ErrIntegrityConflict
	}
	return storageFailure(appfinal.ErrStorage, err)
}
