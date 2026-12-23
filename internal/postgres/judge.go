package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	appjudge "github.com/DaleCoopTP/orchestration-core/internal/application/judge"
	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const judgeReplayReadTimeout = 5 * time.Second

type JudgeStore struct{ pool *pgxpool.Pool }

func NewJudgeStore(pool *pgxpool.Pool) *JudgeStore { return &JudgeStore{pool: pool} }

func (s *JudgeStore) LoadJudgeContext(ctx context.Context, lease queue.Lease) (appjudge.Context, error) {
	if s == nil || s.pool == nil {
		return appjudge.Context{}, appjudge.ErrStorage
	}
	var loaded appjudge.Context
	var token int64
	var transcriptDigest, dialogueTerminalDigest []byte
	err := s.pool.QueryRow(ctx, `
		SELECT judge.id, judge.kind, judge.status, judge.run_id, run.status,
			judge.run_item_id, item.status, judge.dialogue_id, judge.leased_worker,
			judge.lease_token, COALESCE(judge.lease_expires_at > clock_timestamp(), false), judge.attempts,
			run.profile_key, run.profile_version, run.profile_snapshot,
			dialogue.run_id, dialogue.run_item_id, dialogue.transcript_version,
			dialogue.transcript, dialogue.transcript_digest, dialogue.successful_attempt,
			dialogue.stop_reason, dialogue.completed_turn_pairs, dialogue.completed_at,
			dialogue_task.id, dialogue_task.status, dialogue_task.attempts, dialogue_task.terminal_digest,
			EXISTS (SELECT 1 FROM evaluations evaluation WHERE evaluation.judge_task_id = judge.id)
		FROM tasks judge
		JOIN runs run ON run.id = judge.run_id
		JOIN run_items item ON item.id = judge.run_item_id AND item.run_id = judge.run_id
		JOIN dialogues dialogue ON dialogue.id = judge.dialogue_id AND dialogue.run_item_id = judge.run_item_id AND dialogue.run_id = judge.run_id
		JOIN tasks dialogue_task ON dialogue_task.id = dialogue.dialogue_task_id
		WHERE judge.id = $1
	`, lease.TaskID).Scan(
		&loaded.TaskID, &loaded.TaskKind, &loaded.TaskStatus, &loaded.RunID, &loaded.RunStatus,
		&loaded.RunItemID, &loaded.ItemStatus, &loaded.DialogueID, &loaded.LeasedWorker,
		&token, &loaded.LeaseActive, &loaded.Attempt, &loaded.ProfileKey, &loaded.ProfileVersion,
		&loaded.ProfileSnapshot, &loaded.DialogueRunID, &loaded.DialogueRunItemID,
		&loaded.TranscriptVersion, &loaded.Transcript, &transcriptDigest,
		&loaded.DialogueSuccessfulAttempt, &loaded.DialogueStopReason, &loaded.DialogueCompletedPairs, &loaded.DialogueCompletedAt,
		&loaded.DialogueTaskID, &loaded.DialogueTaskStatus, &loaded.DialogueTaskAttempt, &dialogueTerminalDigest, &loaded.EvaluationExists,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return appjudge.Context{}, nil
	}
	if err != nil || token <= 0 || len(transcriptDigest) != 32 || len(dialogueTerminalDigest) != 32 {
		return appjudge.Context{}, storageFailure(appjudge.ErrStorage, err)
	}
	loaded.LeaseToken = uint64(token)
	copy(loaded.TranscriptDigest[:], transcriptDigest)
	copy(loaded.DialogueTaskTerminalDigest[:], dialogueTerminalDigest)
	loaded.ProfileSnapshot = append([]byte(nil), loaded.ProfileSnapshot...)
	loaded.Transcript = append([]byte(nil), loaded.Transcript...)
	return loaded, nil
}

func (s *JudgeStore) CommitJudge(ctx context.Context, success appjudge.Success) error {
	if s == nil || s.pool == nil || validateJudgeSuccess(success) != nil {
		return appjudge.ErrIntegrity
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return storageFailure(appjudge.ErrStorage, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := s.commitJudgeTx(ctx, tx, success); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), judgeReplayReadTimeout)
		defer cancel()
		applied, readErr := s.judgeApplied(readCtx, s.pool, success)
		if readErr == nil && applied {
			return nil
		}
		return storageFailure(appjudge.ErrCommitIndeterminate, err)
	}
	return nil
}

func (s *JudgeStore) commitJudgeTx(ctx context.Context, tx pgx.Tx, success appjudge.Success) error {
	var status domain.TaskStatus
	var kind queue.Kind
	var runID, itemID uuid.UUID
	var dialogueID *uuid.UUID
	var worker *string
	var token int64
	var expiry *time.Time
	var attempts int
	var terminalWorker *string
	err := tx.QueryRow(ctx, `
		SELECT status, kind, run_id, run_item_id, dialogue_id, leased_worker,
			lease_token, lease_expires_at, attempts, terminal_worker
		FROM tasks WHERE id = $1 FOR UPDATE
	`, success.Lease.TaskID).Scan(&status, &kind, &runID, &itemID, &dialogueID, &worker, &token, &expiry, &attempts, &terminalWorker)
	if errors.Is(err, pgx.ErrNoRows) {
		return appjudge.ErrIntegrity
	}
	if err != nil {
		return storageFailure(appjudge.ErrStorage, err)
	}
	if status == domain.TaskDone {
		applied, err := s.judgeApplied(ctx, tx, success)
		if err != nil {
			return storageFailure(appjudge.ErrStorage, err)
		}
		if applied {
			return nil
		}
		return appjudge.ErrIntegrity
	}
	if kind != queue.Judge || runID != success.Lease.RunID || itemID != success.Lease.RunItemID ||
		dialogueID == nil || *dialogueID != success.DialogueID || success.Lease.DialogueID == nil || *success.Lease.DialogueID != success.DialogueID {
		return appjudge.ErrIntegrity
	}
	var databaseNow time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&databaseNow); err != nil {
		return storageFailure(appjudge.ErrStorage, err)
	}
	if status != domain.TaskLeased || worker == nil || *worker != success.Lease.WorkerID || token != int64(success.Lease.Token) ||
		attempts != success.Lease.Attempt || expiry == nil || !expiry.After(databaseNow) || terminalWorker != nil {
		return queue.ErrLeaseLost
	}

	var itemStatus domain.ItemStatus
	var itemRunID uuid.UUID
	if err := tx.QueryRow(ctx, `SELECT status, run_id FROM run_items WHERE id = $1 FOR UPDATE`, itemID).Scan(&itemStatus, &itemRunID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return appjudge.ErrIntegrity
		}
		return storageFailure(appjudge.ErrStorage, err)
	}
	if itemStatus != domain.ItemDialogueDone || itemRunID != runID {
		return appjudge.ErrIntegrity
	}
	var runStatus domain.RunStatus
	if err := tx.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1`, runID).Scan(&runStatus); err != nil {
		return storageFailure(appjudge.ErrStorage, err)
	}
	if runStatus != domain.RunRunning {
		return appjudge.ErrIntegrity
	}
	var conflicting bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM evaluations WHERE judge_task_id = $1 OR run_item_id = $2 OR dialogue_id = $3 OR id = $4)
	`, success.Lease.TaskID, itemID, success.DialogueID, success.EvaluationID).Scan(&conflicting); err != nil {
		return storageFailure(appjudge.ErrStorage, err)
	}
	if conflicting {
		return appjudge.ErrIntegrity
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO evaluations (
			id, run_id, run_item_id, judge_task_id, dialogue_id,
			response_version, validated_response, response_digest,
			verdict, score_basis_points, completed_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
	`, success.EvaluationID, runID, itemID, success.Lease.TaskID, success.DialogueID,
		success.ResponseVersion, success.ValidatedResponse, success.ResponseDigest[:], success.Verdict,
		success.ScoreBasisPoints, databaseNow); err != nil {
		return classifyJudgeWrite(err)
	}
	if command, err := tx.Exec(ctx, `
		UPDATE tasks SET status = 'done', leased_worker = NULL, lease_started_at = NULL,
			lease_expires_at = NULL, terminal_worker = $2, next_attempt_at = NULL,
			last_error_stage = NULL, last_error_code = NULL, terminal_at = $3,
			terminal_digest = $4, updated_at = $3
		WHERE id = $1 AND status = 'leased' AND leased_worker = $2
			AND lease_token = $5 AND lease_expires_at > clock_timestamp()
	`, success.Lease.TaskID, success.Lease.WorkerID, databaseNow, success.ResponseDigest[:], int64(success.Lease.Token)); err != nil {
		return classifyJudgeWrite(err)
	} else if command.RowsAffected() != 1 {
		return queue.ErrLeaseLost
	}
	if command, err := tx.Exec(ctx, `
		UPDATE run_items SET status = 'scored', completed_at = $2
		WHERE id = $1 AND status = 'dialogue_done'
	`, itemID, databaseNow); err != nil {
		return classifyJudgeWrite(err)
	} else if command.RowsAffected() != 1 {
		return appjudge.ErrIntegrity
	}
	return nil
}

func classifyJudgeWrite(err error) error {
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) && len(postgresError.Code) >= 2 && postgresError.Code[:2] == "23" {
		return appjudge.ErrIntegrity
	}
	return storageFailure(appjudge.ErrStorage, err)
}

func validateJudgeSuccess(success appjudge.Success) error {
	if success.Lease.ValidateIdentity() != nil || success.Lease.Kind != queue.Judge || success.Lease.DialogueID == nil ||
		success.Lease.RunID == uuid.Nil || success.Lease.RunItemID == uuid.Nil || success.EvaluationID == uuid.Nil ||
		success.DialogueID == uuid.Nil || *success.Lease.DialogueID != success.DialogueID ||
		success.ResponseVersion != appjudge.ResponseVersionV1 || len(success.ValidatedResponse) == 0 || len(success.ValidatedResponse) > appjudge.MaxResponseBytes ||
		(success.Verdict != "pass" && success.Verdict != "fail") ||
		(success.Verdict == "pass" && success.ScoreBasisPoints != 10000) ||
		(success.Verdict == "fail" && success.ScoreBasisPoints != 0) {
		return appjudge.ErrIntegrity
	}
	var response appjudge.ValidatedResponse
	if err := json.Unmarshal(success.ValidatedResponse, &response); err != nil || response.Schema != appjudge.ResponseSchemaV1 ||
		response.Protocol == "" || response.Identity.RunID != success.Lease.RunID.String() || response.Identity.ItemID != success.Lease.RunItemID.String() ||
		response.Identity.DialogueID != success.DialogueID.String() || response.Identity.Turn != 0 || response.Verdict.Code != success.Verdict ||
		(response.Verdict.Code == "pass" && response.Verdict.Score != 100) || (response.Verdict.Code == "fail" && response.Verdict.Score != 0) {
		return appjudge.ErrIntegrity
	}
	canonical, err := json.Marshal(response)
	if err != nil || !bytes.Equal(canonical, success.ValidatedResponse) || appjudge.ResponseDigest(success.ValidatedResponse) != success.ResponseDigest {
		return appjudge.ErrIntegrity
	}
	return nil
}

func (s *JudgeStore) judgeApplied(ctx context.Context, query rowQuerier, success appjudge.Success) (bool, error) {
	var status domain.TaskStatus
	var kind queue.Kind
	var runID, itemID, dialogueID, evaluationID uuid.UUID
	var attempts int
	var token int64
	var terminalWorker *string
	var terminalDigest, responseDigest []byte
	var responseVersion, verdict string
	var score int
	var itemStatus domain.ItemStatus
	err := query.QueryRow(ctx, `
		SELECT task.status, task.kind, task.run_id, task.run_item_id, task.dialogue_id,
			task.attempts, task.lease_token, task.terminal_worker, task.terminal_digest,
			evaluation.id, evaluation.response_version, evaluation.response_digest,
			evaluation.verdict, evaluation.score_basis_points, item.status
		FROM tasks task
		JOIN evaluations evaluation ON evaluation.judge_task_id = task.id
		JOIN run_items item ON item.id = task.run_item_id
		WHERE task.id = $1
	`, success.Lease.TaskID).Scan(&status, &kind, &runID, &itemID, &dialogueID, &attempts, &token,
		&terminalWorker, &terminalDigest, &evaluationID, &responseVersion, &responseDigest, &verdict, &score, &itemStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return status == domain.TaskDone && kind == queue.Judge && runID == success.Lease.RunID && itemID == success.Lease.RunItemID &&
		dialogueID == success.DialogueID && attempts == success.Lease.Attempt && token == int64(success.Lease.Token) &&
		terminalWorker != nil && *terminalWorker == success.Lease.WorkerID && evaluationID == success.EvaluationID &&
		responseVersion == success.ResponseVersion && verdict == success.Verdict && score == success.ScoreBasisPoints && itemStatus == domain.ItemScored &&
		bytes.Equal(terminalDigest, success.ResponseDigest[:]) && bytes.Equal(responseDigest, success.ResponseDigest[:]), nil
}
