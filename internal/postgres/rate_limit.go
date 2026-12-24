package postgres

import (
	"context"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/ratelimit"
	"github.com/jackc/pgx/v5/pgxpool"
)

type RateLimitStore struct{ pool *pgxpool.Pool }

func NewRateLimitStore(pool *pgxpool.Pool) *RateLimitStore { return &RateLimitStore{pool: pool} }

func (s *RateLimitStore) Reserve(ctx context.Context, name string, count int, interval, idleCredit time.Duration) (time.Duration, error) {
	if s == nil || s.pool == nil || name == "" || count < 1 || interval <= 0 || idleCredit < 0 {
		return 0, ratelimit.ErrInvalidConfiguration
	}
	var first int64
	err := s.pool.QueryRow(ctx, `
		INSERT INTO rate_limits AS limits (name, next_at)
		VALUES ($1, clock_timestamp() + (($2::bigint - $3::bigint) * interval '1 microsecond'))
		ON CONFLICT (name) DO UPDATE
		SET next_at = greatest(limits.next_at, clock_timestamp() - ($3 * interval '1 microsecond')) + ($2 * interval '1 microsecond')
		RETURNING (extract(epoch FROM next_at - clock_timestamp()) * 1000000)::bigint - $2::bigint
	`, name, int64(count)*interval.Microseconds(), idleCredit.Microseconds()).Scan(&first)
	if err != nil {
		return 0, storageFailure(ratelimit.ErrStorage, err)
	}
	return time.Duration(first) * time.Microsecond, nil
}
