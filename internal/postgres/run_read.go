package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	runapp "github.com/DaleCoopTP/orchestration-core/internal/application/run"
	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type RunReader struct {
	pool *pgxpool.Pool
}

func NewRunReader(pool *pgxpool.Pool) *RunReader { return &RunReader{pool: pool} }

func (r *RunReader) ReadStatus(ctx context.Context, runID uuid.UUID) (runapp.Status, error) {
	var status runapp.Status
	var runStatus string
	var profileKey, profileVersion string
	var completedAt *time.Time
	var failureStage, failureCode *string
	var counts [14]int64
	err := r.pool.QueryRow(ctx, `
		SELECT r.status, r.profile_key, r.profile_version, r.created_at, r.started_at,
			r.completed_at, r.failure_stage, r.failure_code,
			(SELECT count(*) FROM run_items WHERE run_id = r.id AND status = 'pending'),
			(SELECT count(*) FROM run_items WHERE run_id = r.id AND status = 'dialogue_done'),
			(SELECT count(*) FROM run_items WHERE run_id = r.id AND status = 'scored'),
			(SELECT count(*) FROM run_items WHERE run_id = r.id AND status = 'failed'),
			(SELECT count(*) FROM tasks WHERE run_id = r.id AND kind = 'dialogue' AND status = 'pending'),
			(SELECT count(*) FROM tasks WHERE run_id = r.id AND kind = 'dialogue' AND status = 'leased'),
			(SELECT count(*) FROM tasks WHERE run_id = r.id AND kind = 'dialogue' AND status = 'done'),
			(SELECT count(*) FROM tasks WHERE run_id = r.id AND kind = 'dialogue' AND status = 'failed'),
			(SELECT count(*) FROM tasks WHERE run_id = r.id AND kind = 'dialogue' AND status = 'dead_letter'),
			(SELECT count(*) FROM tasks WHERE run_id = r.id AND kind = 'judge' AND status = 'pending'),
			(SELECT count(*) FROM tasks WHERE run_id = r.id AND kind = 'judge' AND status = 'leased'),
			(SELECT count(*) FROM tasks WHERE run_id = r.id AND kind = 'judge' AND status = 'done'),
			(SELECT count(*) FROM tasks WHERE run_id = r.id AND kind = 'judge' AND status = 'failed'),
			(SELECT count(*) FROM tasks WHERE run_id = r.id AND kind = 'judge' AND status = 'dead_letter')
		FROM runs r WHERE r.id = $1
	`, runID).Scan(
		&runStatus, &profileKey, &profileVersion, &status.CreatedAt, &status.StartedAt,
		&completedAt, &failureStage, &failureCode,
		&counts[0], &counts[1], &counts[2], &counts[3], &counts[4], &counts[5], &counts[6],
		&counts[7], &counts[8], &counts[9], &counts[10], &counts[11], &counts[12], &counts[13],
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return runapp.Status{}, runapp.ErrRunNotFound
	}
	if err != nil {
		return runapp.Status{}, fmt.Errorf("read run status: %w", err)
	}

	status.RunID = runID
	status.Status = domain.RunStatus(runStatus)
	status.Profile = runapp.Profile{Key: profileKey, Version: profileVersion}
	status.SampleCount = int(counts[0] + counts[1] + counts[2] + counts[3])
	status.ItemCounts = runapp.ItemCounts{Pending: int(counts[0]), DialogueDone: int(counts[1]), Scored: int(counts[2]), Failed: int(counts[3])}
	status.DialogueTaskCounts = taskCounts(counts[4:9])
	status.JudgeTaskCounts = taskCounts(counts[9:14])
	status.CompletedAt = completedAt
	if failureStage != nil || failureCode != nil {
		failure, failureErr := domain.NewSafeFailure(domain.FailureStage(valueOrEmpty(failureStage)), domain.FailureCode(valueOrEmpty(failureCode)))
		if failureErr != nil {
			return runapp.Status{}, runapp.ErrResultInconsistent
		}
		status.Failure = &runapp.Failure{Stage: failure.Stage(), Code: failure.Code()}
	}
	return status, nil
}

func (r *RunReader) ReadResult(ctx context.Context, runID uuid.UUID) (json.RawMessage, error) {
	var status string
	var summary []byte
	err := r.pool.QueryRow(ctx, `
		SELECT r.status, rr.summary
		FROM runs r LEFT JOIN run_results rr ON rr.run_id = r.id
		WHERE r.id = $1
	`, runID).Scan(&status, &summary)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, runapp.ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read run result: %w", err)
	}
	if status == string(domain.RunRunning) || status == string(domain.RunAggregating) {
		return nil, runapp.ErrResultNotReady
	}
	if (status != string(domain.RunCompleted) && status != string(domain.RunFailed)) || !json.Valid(summary) {
		return nil, runapp.ErrResultInconsistent
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(summary, &object); err != nil || object == nil {
		return nil, runapp.ErrResultInconsistent
	}
	return json.RawMessage(summary), nil
}

func taskCounts(values []int64) runapp.TaskCounts {
	return runapp.TaskCounts{Pending: int(values[0]), Leased: int(values[1]), Done: int(values[2]), Failed: int(values[3]), DeadLetter: int(values[4])}
}

func valueOrEmpty(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
