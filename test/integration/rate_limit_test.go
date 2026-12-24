//go:build integration

package integration_test

import (
	"context"
	"sync"
	"testing"
	"time"

	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/ratelimit"
	"github.com/jackc/pgx/v5/pgxpool"
)

func assertSharedRateLimit(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	store := pgstore.NewRateLimitStore(pool)

	t.Run("reservations never overlap", func(t *testing.T) {
		const interval = 100 * time.Millisecond
		first, err := store.Reserve(ctx, "sequence", 5, interval, 0)
		if err != nil || first > 0 || first < -50*time.Millisecond {
			t.Fatalf("first slot in %v, %v; want now", first, err)
		}
		second, err := store.Reserve(ctx, "sequence", 1, interval, 0)
		if err != nil || second < 400*time.Millisecond || second > 500*time.Millisecond {
			t.Fatalf("slot after five others in %v, %v", second, err)
		}
		if other, err := store.Reserve(ctx, "independent", 1, interval, 0); err != nil || other > 0 {
			t.Fatalf("another limit waited %v, %v", other, err)
		}
	})

	t.Run("processes share one limit", func(t *testing.T) {
		const processes, calls, perSecond = 4, 50, 200
		var group sync.WaitGroup
		startedAt := time.Now()
		for range processes {
			limiter, err := ratelimit.New(store, "shared", perSecond)
			if err != nil {
				t.Fatal(err)
			}
			for range calls {
				group.Go(func() {
					if err := limiter.Wait(ctx); err != nil {
						t.Error(err)
					}
				})
			}
		}
		group.Wait()
		// 200 calls with a burst of 20 leave 180 to space at 200 per second.
		if elapsed := time.Since(startedAt); elapsed < 880*time.Millisecond || elapsed > 3*time.Second {
			t.Fatalf("elapsed = %v, want about 900ms", elapsed)
		}
	})
}
