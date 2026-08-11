package postgres

import (
	"bytes"
	"context"
	"fmt"

	runapp "github.com/DaleCoopTP/orchestration-core/internal/application/run"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type RunCreator struct {
	pool *pgxpool.Pool
}

func NewRunCreator(pool *pgxpool.Pool) *RunCreator { return &RunCreator{pool: pool} }

func (c *RunCreator) Lookup(ctx context.Context, key string, requestHash [32]byte) (runapp.CreateResult, bool, error) {
	var runID uuid.UUID
	var existingHash []byte
	err := c.pool.QueryRow(ctx, `
		SELECT id, request_hash
		FROM runs
		WHERE idempotency_key = $1
	`, key).Scan(&runID, &existingHash)
	if err == pgx.ErrNoRows {
		return runapp.CreateResult{}, false, nil
	}
	if err != nil {
		return runapp.CreateResult{}, false, fmt.Errorf("look up idempotent run: %w", err)
	}
	if !bytes.Equal(existingHash, requestHash[:]) {
		return runapp.CreateResult{}, false, runapp.ErrIdempotencyConflict
	}
	return runapp.CreateResult{RunID: runID, Replayed: true}, true, nil
}

func (c *RunCreator) CreateGraph(ctx context.Context, graph runapp.Graph) (result runapp.CreateResult, err error) {
	tx, err := c.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return runapp.CreateResult{}, fmt.Errorf("begin create run transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var insertedID uuid.UUID
	err = tx.QueryRow(ctx, `
		INSERT INTO runs (
			id, status, idempotency_key, request_hash, profile_key, profile_version,
			profile_snapshot, seed_root, manifest_hash, next_finalization_at
		) VALUES ($1, 'running', $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING id
	`,
		graph.RunID, graph.IdempotencyKey, graph.RequestHash[:], graph.ProfileIdentity.Key,
		graph.ProfileIdentity.Version, graph.ProfileSnapshot, graph.SeedRoot[:], graph.ManifestHash[:],
		graph.NextFinalization,
	).Scan(&insertedID)
	if err != nil && err != pgx.ErrNoRows {
		return runapp.CreateResult{}, fmt.Errorf("insert run: %w", err)
	}
	if err == pgx.ErrNoRows {
		var existingID uuid.UUID
		var existingHash []byte
		if err = tx.QueryRow(ctx, `
			SELECT id, request_hash
			FROM runs
			WHERE idempotency_key = $1
		`, graph.IdempotencyKey).Scan(&existingID, &existingHash); err != nil {
			return runapp.CreateResult{}, fmt.Errorf("read idempotent run: %w", err)
		}
		if !bytes.Equal(existingHash, graph.RequestHash[:]) {
			return runapp.CreateResult{}, runapp.ErrIdempotencyConflict
		}
		if err = tx.Commit(ctx); err != nil {
			return runapp.CreateResult{}, fmt.Errorf("commit run replay: %w", err)
		}
		return runapp.CreateResult{RunID: existingID, Replayed: true}, nil
	}

	for _, item := range graph.Items {
		if _, err = tx.Exec(ctx, `
			INSERT INTO run_items (id, run_id, ordinal, sample_index, item_seed, status)
			VALUES ($1, $2, $3, $4, $5, 'pending')
		`, item.ItemID, graph.RunID, item.Ordinal, item.SampleIndex, item.Seed[:]); err != nil {
			return runapp.CreateResult{}, fmt.Errorf("insert run item: %w", err)
		}
		if _, err = tx.Exec(ctx, `
			INSERT INTO tasks (
				id, kind, run_id, run_item_id, status, attempts, max_attempts,
				lease_token, next_attempt_at
			) VALUES ($1, 'dialogue', $2, $3, 'pending', 0, $4, 0, $5)
		`, item.TaskID, graph.RunID, item.ItemID, item.MaxAttempts, item.NextAttemptAt); err != nil {
			return runapp.CreateResult{}, fmt.Errorf("insert dialogue task: %w", err)
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return runapp.CreateResult{}, fmt.Errorf("commit create run transaction: %w", err)
	}
	return runapp.CreateResult{RunID: graph.RunID}, nil
}
