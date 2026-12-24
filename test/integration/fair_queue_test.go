//go:build integration

package integration_test

import (
	"context"
	"testing"

	appdialogue "github.com/DaleCoopTP/orchestration-core/internal/application/dialogue"
	runapp "github.com/DaleCoopTP/orchestration-core/internal/application/run"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/deterministic"
	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/profiles"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func assertFairQueue(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	profile := profiles.SyntheticEchoProfile()
	registry, err := profiles.NewRegistry(profile)
	if err != nil {
		t.Fatal(err)
	}
	creator := pgstore.NewRunCreator(pool)
	service := runapp.NewService(registry, creator, runapp.UUIDv7Source{}, runapp.RandomSeedSource{})
	create := func(samples int) uuid.UUID {
		t.Helper()
		result, err := service.Create(ctx, runapp.CreateCommand{IdempotencyKey: "fair-" + uuid.NewString(), Profile: profile.Identity(), SampleCount: samples})
		if err != nil {
			t.Fatal(err)
		}
		return result.RunID
	}
	store := pgstore.NewTaskQueue(pool)
	next := func() queue.Lease {
		t.Helper()
		lease, found, err := store.Claim(ctx, claim(queue.Dialogue, "fair-worker"))
		if err != nil || !found {
			t.Fatalf("claim = %t, %v", found, err)
		}
		return lease
	}

	t.Run("a small run does not wait for a large one", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		large := create(50)
		for range 10 {
			next()
		}
		small := create(3)
		claims := map[uuid.UUID]int{}
		for range 6 {
			claims[next().RunID]++
		}
		if claims[large] != 3 || claims[small] != 3 {
			t.Fatalf("claims after the small run arrived = large %d, small %d; want 3 and 3", claims[large], claims[small])
		}
		// Runs that keep arriving cannot starve the tail of the large run.
		for range 5 {
			create(5)
			for range 10 {
				claims[next().RunID]++
			}
		}
		if claims[large] < 20 {
			t.Fatalf("large run received %d of 56 claims", claims[large])
		}
	})

	t.Run("tasks in backoff are skipped", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		delayed := create(1)
		if _, err := pool.Exec(ctx, `UPDATE tasks SET next_attempt_at = clock_timestamp() + interval '1 hour' WHERE run_id = $1`, delayed); err != nil {
			t.Fatal(err)
		}
		ready := create(1)
		if lease := next(); lease.RunID != ready {
			t.Fatal("a task in backoff was claimed")
		}
	})

	t.Run("judge work keeps the rank of its dialogue", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		create(3)
		next()
		next()
		lease := next()
		dialogues := pgstore.NewDialogueStore(pool)
		handler := appdialogue.NewService(dialogues, dialogues, appdialogue.StaticSimulatorResolver{Mode: "deterministic", Simulator: deterministic.Adapters{}},
			deterministic.Adapters{}, appdialogue.UUIDv7Source{})
		if err := handler.Handle(ctx, lease); err != nil {
			t.Fatal(err)
		}
		var rank int64
		if err := pool.QueryRow(ctx, `SELECT fair_rank FROM tasks WHERE run_item_id = $1 AND kind = 'judge'`, lease.RunItemID).Scan(&rank); err != nil || rank != 2 {
			t.Fatalf("judge rank = %d, %v; want 2", rank, err)
		}
	})

	t.Run("pending work is counted up to a limit", func(t *testing.T) {
		resetQueueGraph(t, ctx, pool)
		create(7)
		next()
		for limit, want := range map[int]int{100: 6, 4: 4} {
			if got, err := creator.PendingTasks(ctx, limit); err != nil || got != want {
				t.Fatalf("PendingTasks(%d) = %d, %v; want %d", limit, got, err, want)
			}
		}
	})
}
