package postgres

import (
	"context"
	"errors"

	"github.com/DaleCoopTP/orchestration-core/internal/observability"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type SamplerStore struct{ pool *pgxpool.Pool }

func NewSamplerStore(pool *pgxpool.Pool) *SamplerStore { return &SamplerStore{pool: pool} }

func (s *SamplerStore) Sample(ctx context.Context) (observability.Snapshot, error) {
	if s == nil || s.pool == nil {
		return observability.Snapshot{}, errors.New("sampler storage unavailable")
	}
	tasks, err := s.pool.Query(ctx, `SELECT kind, status, count(*) FROM tasks GROUP BY kind, status`)
	if err != nil {
		return observability.Snapshot{}, err
	}
	defer tasks.Close()
	snapshot := observability.Snapshot{}
	for tasks.Next() {
		var count observability.TaskCount
		if err := tasks.Scan(&count.Kind, &count.Status, &count.Count); err != nil {
			return observability.Snapshot{}, err
		}
		snapshot.Tasks = append(snapshot.Tasks, count)
	}
	if err := tasks.Err(); err != nil {
		return observability.Snapshot{}, err
	}
	runs, err := s.pool.Query(ctx, `SELECT status, count(*) FROM runs GROUP BY status`)
	if err != nil {
		return observability.Snapshot{}, err
	}
	defer runs.Close()
	for runs.Next() {
		var count observability.RunCount
		if err := runs.Scan(&count.Status, &count.Count); err != nil {
			return observability.Snapshot{}, err
		}
		snapshot.Runs = append(snapshot.Runs, count)
	}
	if err := runs.Err(); err != nil {
		return observability.Snapshot{}, err
	}
	return snapshot, nil
}

var _ = pgx.ErrNoRows
