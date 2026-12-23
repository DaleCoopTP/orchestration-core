package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"

	appdialogue "github.com/DaleCoopTP/orchestration-core/internal/application/dialogue"
	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const dialogueReplayReadTimeout = 5 * time.Second

type DialogueStore struct{ pool *pgxpool.Pool }

func NewDialogueStore(pool *pgxpool.Pool) *DialogueStore { return &DialogueStore{pool: pool} }

func (s *DialogueStore) LoadDialogueContext(ctx context.Context, lease queue.Lease) (appdialogue.Context, error) {
	if s == nil || s.pool == nil {
		return appdialogue.Context{}, appdialogue.ErrStorage
	}
	var loaded appdialogue.Context
	var token int64
	err := s.pool.QueryRow(ctx, `
		SELECT task.id, task.kind, task.status, task.run_id, run.status,
			task.run_item_id, item.status, run.profile_key, run.profile_version,
			run.profile_snapshot, item.item_seed, task.leased_worker,
			task.lease_token, COALESCE(task.lease_expires_at > clock_timestamp(), false), task.attempts,
			EXISTS (SELECT 1 FROM dialogues dialogue WHERE dialogue.dialogue_task_id = task.id)
		FROM tasks task
		JOIN runs run ON run.id = task.run_id
		JOIN run_items item ON item.id = task.run_item_id AND item.run_id = task.run_id
		WHERE task.id = $1
	`, lease.TaskID).Scan(
		&loaded.TaskID, &loaded.TaskKind, &loaded.TaskStatus, &loaded.RunID, &loaded.RunStatus,
		&loaded.RunItemID, &loaded.ItemStatus, &loaded.ProfileKey, &loaded.ProfileVersion,
		&loaded.ProfileSnapshot, &loaded.ItemSeed, &loaded.LeasedWorker, &token,
		&loaded.LeaseActive, &loaded.Attempt, &loaded.DialogueExists,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return appdialogue.Context{}, nil
	}
	if err != nil || token <= 0 {
		return appdialogue.Context{}, storageFailure(appdialogue.ErrStorage, err)
	}
	loaded.LeaseToken = uint64(token)
	loaded.ProfileSnapshot = append([]byte(nil), loaded.ProfileSnapshot...)
	loaded.ItemSeed = append([]byte(nil), loaded.ItemSeed...)
	return loaded, nil
}

func (s *DialogueStore) CommitDialogue(ctx context.Context, success appdialogue.Success) error {
	if s == nil || s.pool == nil || validateDialogueSuccess(success) != nil {
		return appdialogue.ErrIntegrity
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return storageFailure(appdialogue.ErrStorage, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := s.commitDialogueTx(ctx, tx, success); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dialogueReplayReadTimeout)
		defer cancel()
		applied, readErr := s.dialogueApplied(readCtx, s.pool, success)
		if readErr == nil && applied {
			return nil
		}
		return storageFailure(appdialogue.ErrCommitIndeterminate, err)
	}
	return nil
}

type rowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (s *DialogueStore) commitDialogueTx(ctx context.Context, tx pgx.Tx, success appdialogue.Success) error {
	var status domain.TaskStatus
	var kind queue.Kind
	var runID, itemID uuid.UUID
	var worker *string
	var token int64
	var expiry *time.Time
	var attempts int
	var terminalWorker *string
	err := tx.QueryRow(ctx, `
		SELECT status, kind, run_id, run_item_id, leased_worker, lease_token,
			lease_expires_at, attempts, terminal_worker
		FROM tasks WHERE id = $1 FOR UPDATE
	`, success.Lease.TaskID).Scan(&status, &kind, &runID, &itemID, &worker, &token, &expiry, &attempts, &terminalWorker)
	if errors.Is(err, pgx.ErrNoRows) {
		return appdialogue.ErrIntegrity
	}
	if err != nil {
		return storageFailure(appdialogue.ErrStorage, err)
	}
	if status == domain.TaskDone {
		applied, err := s.dialogueApplied(ctx, tx, success)
		if err != nil {
			return storageFailure(appdialogue.ErrStorage, err)
		}
		if applied {
			return nil
		}
		return appdialogue.ErrIntegrity
	}
	if kind != queue.Dialogue || runID != success.Lease.RunID || itemID != success.Lease.RunItemID {
		return appdialogue.ErrIntegrity
	}
	var databaseNow time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&databaseNow); err != nil {
		return storageFailure(appdialogue.ErrStorage, err)
	}
	if status != domain.TaskLeased || worker == nil || *worker != success.Lease.WorkerID || token != int64(success.Lease.Token) ||
		attempts != success.Lease.Attempt || expiry == nil || !expiry.After(databaseNow) || terminalWorker != nil {
		return queue.ErrLeaseLost
	}

	var itemStatus domain.ItemStatus
	var itemRunID uuid.UUID
	if err := tx.QueryRow(ctx, `SELECT status, run_id FROM run_items WHERE id = $1 FOR UPDATE`, itemID).Scan(&itemStatus, &itemRunID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return appdialogue.ErrIntegrity
		}
		return storageFailure(appdialogue.ErrStorage, err)
	}
	if itemStatus != domain.ItemPending || itemRunID != runID {
		return appdialogue.ErrIntegrity
	}
	var runStatus domain.RunStatus
	if err := tx.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1`, runID).Scan(&runStatus); err != nil {
		return storageFailure(appdialogue.ErrStorage, err)
	}
	if runStatus != domain.RunRunning {
		return appdialogue.ErrIntegrity
	}
	var conflicting bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM dialogues WHERE dialogue_task_id = $1 OR run_item_id = $2 OR id = $3)
			OR EXISTS (SELECT 1 FROM tasks WHERE kind = 'judge' AND run_item_id = $2)
	`, success.Lease.TaskID, itemID, success.DialogueID).Scan(&conflicting); err != nil {
		return storageFailure(appdialogue.ErrStorage, err)
	}
	if conflicting {
		return appdialogue.ErrIntegrity
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO dialogues (
			id, run_id, run_item_id, dialogue_task_id, successful_attempt,
			transcript_version, transcript, transcript_digest, stop_reason,
			completed_turn_pairs, completed_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
	`, success.DialogueID, runID, itemID, success.Lease.TaskID, success.Lease.Attempt,
		success.TranscriptVersion, success.Transcript, success.TranscriptDigest[:], success.StopReason,
		success.CompletedPairs, databaseNow); err != nil {
		return classifyDialogueWrite(err)
	}
	if command, err := tx.Exec(ctx, `
		UPDATE run_items SET status = 'dialogue_done', dialogue_completed_at = $2
		WHERE id = $1 AND status = 'pending'
	`, itemID, databaseNow); err != nil {
		return classifyDialogueWrite(err)
	} else if command.RowsAffected() != 1 {
		return appdialogue.ErrIntegrity
	}
	if command, err := tx.Exec(ctx, `
		UPDATE tasks SET status = 'done', leased_worker = NULL, lease_started_at = NULL,
			lease_expires_at = NULL, terminal_worker = $2, next_attempt_at = NULL,
			last_error_stage = NULL, last_error_code = NULL, terminal_at = $3,
			terminal_digest = $4, updated_at = $3
		WHERE id = $1 AND status = 'leased' AND leased_worker = $2
			AND lease_token = $5 AND lease_expires_at > clock_timestamp()
	`, success.Lease.TaskID, success.Lease.WorkerID, databaseNow, success.TranscriptDigest[:], int64(success.Lease.Token)); err != nil {
		return classifyDialogueWrite(err)
	} else if command.RowsAffected() != 1 {
		return appdialogue.ErrIntegrity
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO tasks (
			id, kind, run_id, run_item_id, dialogue_id, status, attempts,
			max_attempts, lease_token, next_attempt_at, created_at, updated_at, fair_rank
		) SELECT $1,'judge',$2,$3,$4,'pending',0,$5,0,$6,$6,$6, fair_rank FROM tasks WHERE id = $7
	`, success.JudgeTaskID, runID, itemID, success.DialogueID, queue.DefaultMaxAttempts, databaseNow, success.Lease.TaskID); err != nil {
		return classifyDialogueWrite(err)
	}
	return nil
}

func classifyDialogueWrite(err error) error {
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) && len(postgresError.Code) >= 2 && postgresError.Code[:2] == "23" {
		return appdialogue.ErrIntegrity
	}
	return storageFailure(appdialogue.ErrStorage, err)
}

func validateDialogueSuccess(success appdialogue.Success) error {
	if success.Lease.ValidateIdentity() != nil || success.Lease.Kind != queue.Dialogue || success.Lease.RunID == uuid.Nil || success.Lease.RunItemID == uuid.Nil ||
		success.DialogueID == uuid.Nil || success.JudgeTaskID == uuid.Nil || success.DialogueID == success.JudgeTaskID ||
		success.TranscriptVersion != appdialogue.TranscriptVersionV1 || len(success.Transcript) == 0 || len(success.Transcript) > appdialogue.MaxTranscriptBytes ||
		success.CompletedPairs < 1 || success.CompletedPairs > int(domain.MaxDialogueTurnPairsV1) {
		return appdialogue.ErrIntegrity
	}
	var transcript appdialogue.Transcript
	if err := json.Unmarshal(success.Transcript, &transcript); err != nil || transcript.Validate() != nil || len(transcript.Pairs) != success.CompletedPairs {
		return appdialogue.ErrIntegrity
	}
	canonical, _, canonicalErr := transcript.Canonical()
	if canonicalErr != nil || !bytes.Equal(canonical, success.Transcript) || !bytes.Equal(success.TranscriptDigest[:], digestBytes(success.Transcript)) {
		return appdialogue.ErrIntegrity
	}
	decisionReason := success.StopReason
	if decisionReason == "" {
		return appdialogue.ErrIntegrity
	}
	return nil
}

func digestBytes(data []byte) []byte {
	digest := sha256Sum(data)
	return digest[:]
}

func sha256Sum(data []byte) [32]byte {
	return sha256.Sum256(data)
}

func (s *DialogueStore) dialogueApplied(ctx context.Context, query rowQuerier, success appdialogue.Success) (bool, error) {
	var status domain.TaskStatus
	var kind queue.Kind
	var attempts int
	var token int64
	var terminalWorker *string
	var terminalDigest, transcriptDigest []byte
	var runID, itemID, dialogueID, judgeTaskID uuid.UUID
	var completedPairs int
	var stopReason string
	err := query.QueryRow(ctx, `
		SELECT task.status, task.kind, task.run_id, task.run_item_id,
			task.attempts, task.lease_token, task.terminal_worker,
			task.terminal_digest, dialogue.id, dialogue.transcript_digest,
			dialogue.completed_turn_pairs, dialogue.stop_reason, judge.id
		FROM tasks task
		JOIN dialogues dialogue ON dialogue.dialogue_task_id = task.id
		JOIN tasks judge ON judge.kind = 'judge' AND judge.run_item_id = task.run_item_id
		WHERE task.id = $1
	`, success.Lease.TaskID).Scan(&status, &kind, &runID, &itemID, &attempts, &token, &terminalWorker, &terminalDigest,
		&dialogueID, &transcriptDigest, &completedPairs, &stopReason, &judgeTaskID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return status == domain.TaskDone && kind == queue.Dialogue && runID == success.Lease.RunID && itemID == success.Lease.RunItemID &&
		attempts == success.Lease.Attempt && token == int64(success.Lease.Token) &&
		terminalWorker != nil && *terminalWorker == success.Lease.WorkerID && dialogueID == success.DialogueID && judgeTaskID == success.JudgeTaskID &&
		completedPairs == success.CompletedPairs && stopReason == string(success.StopReason) && bytes.Equal(terminalDigest, success.TranscriptDigest[:]) &&
		bytes.Equal(transcriptDigest, success.TranscriptDigest[:]), nil
}
