//go:build integration

package integration_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	appfinal "github.com/DaleCoopTP/orchestration-core/internal/application/finalization"
	appjudge "github.com/DaleCoopTP/orchestration-core/internal/application/judge"
	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func assertFinalization(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	policy := appfinal.DefaultPolicy()
	store := pgstore.NewFinalizationStore(pool)

	t.Run("not ready run is not acquired", func(t *testing.T) {
		disableFinalizationCandidates(t, ctx, pool)
		runID, itemID, taskID := uuid.New(), uuid.New(), uuid.New()
		insertRunningRun(t, ctx, pool, runID.String(), "final-not-ready-"+runID.String())
		insertPendingItem(t, ctx, pool, itemID.String(), runID.String(), 0, 0)
		insertPendingTask(t, ctx, pool, taskID.String(), "dialogue", runID.String(), itemID.String(), "")
		makeFinalizationDue(t, ctx, pool, runID)
		if _, found, err := store.Acquire(ctx, "finalizer", policy); err != nil || found {
			t.Fatalf("acquire = %t/%v", found, err)
		}
	})

	t.Run("technical terminal failure is ready", func(t *testing.T) {
		disableFinalizationCandidates(t, ctx, pool)
		runID := prepareTechnicalFinalizationRun(t, ctx, pool)
		lease, found, err := store.Acquire(ctx, "technical-finalizer", policy)
		if err != nil || !found || lease.RunID != runID {
			t.Fatalf("acquire = %+v/%t/%v", lease, found, err)
		}
		snapshot, err := store.LoadSnapshot(ctx, lease)
		if err != nil {
			t.Fatal(err)
		}
		result, err := appfinal.BuildResult(snapshot, nil)
		if err != nil {
			t.Fatal(err)
		}
		if result.TerminalStatus != domain.RunFailed {
			t.Fatalf("status = %s", result.TerminalStatus)
		}
		if err := store.CommitResult(ctx, lease, result); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("finished run is acquired by id once", func(t *testing.T) {
		disableFinalizationCandidates(t, ctx, pool)
		openID, itemID := uuid.New(), uuid.New()
		insertRunningRun(t, ctx, pool, openID.String(), "final-open-"+openID.String())
		insertPendingItem(t, ctx, pool, itemID.String(), openID.String(), 0, 0)
		insertPendingTask(t, ctx, pool, uuid.NewString(), "dialogue", openID.String(), itemID.String(), "")
		if _, found, err := store.AcquireRun(ctx, openID, "worker", policy); err != nil || found {
			t.Fatalf("open run acquire = %t/%v", found, err)
		}
		service, err := appfinal.NewService(store, policy)
		if err != nil {
			t.Fatal(err)
		}
		runID := prepareCompletedFinalizationRun(t, ctx, pool, "by-id", "pass")
		var group sync.WaitGroup
		errs := make(chan error, 16)
		for range cap(errs) {
			group.Go(func() { errs <- service.FinalizeIfFinished(ctx, runID, "worker") })
		}
		group.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("contender: %v", err)
			}
		}
		var status domain.RunStatus
		var attempts, results int
		if err := pool.QueryRow(ctx, `SELECT status, finalization_attempts, (SELECT count(*) FROM run_results WHERE run_id=runs.id) FROM runs WHERE id=$1`, runID).
			Scan(&status, &attempts, &results); err != nil || status != domain.RunCompleted || attempts != 1 || results != 1 {
			t.Fatalf("run = %s attempts=%d results=%d error=%v", status, attempts, results, err)
		}
	})

	t.Run("32 contenders have one current winner", func(t *testing.T) {
		disableFinalizationCandidates(t, ctx, pool)
		runID := prepareCompletedFinalizationRun(t, ctx, pool, "contenders", "pass")
		start := make(chan struct{})
		results := make(chan bool, 32)
		errs := make(chan error, 32)
		var group sync.WaitGroup
		for index := 0; index < 32; index++ {
			index := index
			group.Add(1)
			go func() {
				defer group.Done()
				<-start
				lease, found, err := store.Acquire(ctx, "worker-"+string(rune('a'+index)), policy)
				errs <- err
				results <- found && lease.RunID == runID
			}()
		}
		close(start)
		group.Wait()
		close(results)
		close(errs)
		winners := 0
		for found := range results {
			if found {
				winners++
			}
		}
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		if winners != 1 {
			t.Fatalf("winners = %d", winners)
		}
	})

	t.Run("unexpired owner retained and expired owner fenced", func(t *testing.T) {
		disableFinalizationCandidates(t, ctx, pool)
		runID := prepareCompletedFinalizationRun(t, ctx, pool, "takeover", "pass")
		first, found, err := store.Acquire(ctx, "owner-one", policy)
		if err != nil || !found {
			t.Fatalf("first = %t/%v", found, err)
		}
		snapshot, err := store.LoadSnapshot(ctx, first)
		if err != nil {
			t.Fatal(err)
		}
		staleResult, err := appfinal.BuildResult(snapshot, nil)
		if err != nil {
			t.Fatal(err)
		}
		makeFinalizationDue(t, ctx, pool, runID)
		resumed, found, err := store.Acquire(ctx, "owner-one", policy)
		if err != nil || !found || resumed.Token != first.Token || resumed.Attempt != first.Attempt || !resumed.ExpiresAt.Equal(first.ExpiresAt) {
			t.Fatalf("current-owner resume = %+v/%t/%v", resumed, found, err)
		}
		if _, found, err := store.Acquire(ctx, "owner-two", policy); err != nil || found {
			t.Fatalf("unexpired replacement = %t/%v", found, err)
		}
		if _, err := pool.Exec(ctx, `UPDATE runs SET finalization_lease_expires_at=clock_timestamp()-interval '1 second',next_finalization_at=clock_timestamp()-interval '1 second' WHERE id=$1`, runID); err != nil {
			t.Fatal(err)
		}
		second, found, err := store.Acquire(ctx, "owner-two", policy)
		if err != nil || !found || second.Token != first.Token+1 {
			t.Fatalf("takeover = %+v/%t/%v", second, found, err)
		}
		if err := store.CommitResult(ctx, first, staleResult); !errors.Is(err, appfinal.ErrLeaseLost) {
			t.Fatalf("stale commit = %v", err)
		}
		fresh, err := store.LoadSnapshot(ctx, second)
		if err != nil {
			t.Fatal(err)
		}
		result, err := appfinal.BuildResult(fresh, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.CommitResult(ctx, second, result); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("terminal commit replay and conflict", func(t *testing.T) {
		disableFinalizationCandidates(t, ctx, pool)
		prepareCompletedFinalizationRun(t, ctx, pool, "replay", "fail")
		lease, found, err := store.Acquire(ctx, "replay-owner", policy)
		if err != nil || !found {
			t.Fatalf("acquire = %t/%v", found, err)
		}
		snapshot, err := store.LoadSnapshot(ctx, lease)
		if err != nil {
			t.Fatal(err)
		}
		result, err := appfinal.BuildResult(snapshot, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.CommitResult(ctx, lease, result); err != nil {
			t.Fatal(err)
		}
		if err := store.CommitResult(ctx, lease, result); err != nil {
			t.Fatalf("exact replay = %v", err)
		}
		failure := appfinal.SafeFailure{Stage: domain.FailureStageFinalization, Code: appfinal.IntegrityCode}
		conflict, err := appfinal.BuildResult(snapshot, &failure)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.CommitResult(ctx, lease, conflict); !errors.Is(err, appfinal.ErrIntegrityConflict) {
			t.Fatalf("conflict = %v", err)
		}
		var status string
		var resultCount int
		if err := pool.QueryRow(ctx, `SELECT status,(SELECT count(*) FROM run_results WHERE run_id=runs.id) FROM runs WHERE id=$1`, lease.RunID).Scan(&status, &resultCount); err != nil {
			t.Fatal(err)
		}
		if status != "completed" || resultCount != 1 {
			t.Fatalf("terminal state = %s/%d", status, resultCount)
		}
	})

	t.Run("retry takeover and exhaustion produce failed JSON", func(t *testing.T) {
		disableFinalizationCandidates(t, ctx, pool)
		runID := prepareCompletedFinalizationRun(t, ctx, pool, "exhaustion", "pass")
		for attempt := 1; attempt < policy.MaxAttempts; attempt++ {
			lease, found, err := store.Acquire(ctx, "retry-owner", policy)
			if err != nil || !found {
				t.Fatalf("attempt %d = %t/%v", attempt, found, err)
			}
			delay, _ := policy.RetryDelay(lease.Attempt)
			if err := store.ScheduleRetry(ctx, lease, delay); err != nil {
				t.Fatal(err)
			}
			makeFinalizationDue(t, ctx, pool, runID)
		}
		lease, found, err := store.Acquire(ctx, "retry-owner", policy)
		if err != nil || !found || lease.Attempt != policy.MaxAttempts {
			t.Fatalf("last attempt = %+v/%t/%v", lease, found, err)
		}
		fault := &failFirstCommitStore{Store: store}
		service, err := appfinal.NewService(fault, policy)
		if err != nil {
			t.Fatal(err)
		}
		if err := service.Process(ctx, lease); err != nil {
			t.Fatal(err)
		}
		var status, stage, code string
		var summary []byte
		if err := pool.QueryRow(ctx, `SELECT run.status,run.failure_stage,run.failure_code,result.summary FROM runs run JOIN run_results result ON result.run_id=run.id WHERE run.id=$1`, runID).Scan(&status, &stage, &code, &summary); err != nil {
			t.Fatal(err)
		}
		if status != "failed" || stage != "finalization" || code != "attempts_exhausted" || len(summary) == 0 {
			t.Fatalf("exhausted = %s/%s/%s/%s", status, stage, code, summary)
		}
	})

	t.Run("last attempt crash has separately fenced exhaustion recovery", func(t *testing.T) {
		disableFinalizationCandidates(t, ctx, pool)
		runID := prepareCompletedFinalizationRun(t, ctx, pool, "crash-exhaustion", "pass")
		for attempt := 1; attempt < policy.MaxAttempts; attempt++ {
			lease, found, err := store.Acquire(ctx, "crash-owner", policy)
			if err != nil || !found {
				t.Fatalf("attempt %d = %t/%v", attempt, found, err)
			}
			delay, _ := policy.RetryDelay(lease.Attempt)
			if err := store.ScheduleRetry(ctx, lease, delay); err != nil {
				t.Fatal(err)
			}
			makeFinalizationDue(t, ctx, pool, runID)
		}
		last, found, err := store.Acquire(ctx, "crashed-owner", policy)
		if err != nil || !found || last.Attempt != policy.MaxAttempts || last.RecoveryToken != 0 {
			t.Fatalf("last lease = %+v/%t/%v", last, found, err)
		}
		snapshot, err := store.LoadSnapshot(ctx, last)
		if err != nil {
			t.Fatal(err)
		}
		staleResult, err := appfinal.BuildResult(snapshot, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `UPDATE runs SET finalization_lease_expires_at=clock_timestamp()-interval '1 second',next_finalization_at=clock_timestamp()-interval '1 second' WHERE id=$1`, runID); err != nil {
			t.Fatal(err)
		}
		recoveryLease, found, err := store.Acquire(ctx, "recovery-owner", policy)
		if err != nil || !found || recoveryLease.Attempt != last.Attempt || recoveryLease.Token != last.Token || recoveryLease.RecoveryToken != 1 {
			t.Fatalf("recovery lease = %+v/%t/%v", recoveryLease, found, err)
		}
		if err := store.CommitResult(ctx, last, staleResult); !errors.Is(err, appfinal.ErrLeaseLost) {
			t.Fatalf("stale last-attempt commit = %v", err)
		}
		service, _ := appfinal.NewService(store, policy)
		if err := service.Process(ctx, recoveryLease); err != nil {
			t.Fatal(err)
		}
		var status, code string
		if err := pool.QueryRow(ctx, `SELECT status,failure_code FROM runs WHERE id=$1`, runID).Scan(&status, &code); err != nil {
			t.Fatal(err)
		}
		if status != "failed" || code != "attempts_exhausted" {
			t.Fatalf("recovered = %s/%s", status, code)
		}
	})

	t.Run("maintenance tick recovers lost trigger", func(t *testing.T) {
		disableFinalizationCandidates(t, ctx, pool)
		runID := prepareCompletedFinalizationRun(t, ctx, pool, "scanner", "pass")
		var status string
		if err := pool.QueryRow(ctx, `SELECT status FROM runs WHERE id=$1`, runID).Scan(&status); err != nil || status != "running" {
			t.Fatalf("before scanner = %s/%v", status, err)
		}
		service, _ := appfinal.NewService(store, policy)
		scanner, _ := appfinal.NewScanner(store, service, policy, "maintenance", appfinal.SystemTickerFactory{}, 8)
		if err := scanner.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(ctx, `SELECT status FROM runs WHERE id=$1`, runID).Scan(&status); err != nil || status != "completed" {
			t.Fatalf("after scanner = %s/%v", status, err)
		}
	})
}

type failFirstCommitStore struct {
	appfinal.Store
	once sync.Once
}

func (s *failFirstCommitStore) CommitResult(ctx context.Context, lease appfinal.Lease, result appfinal.Result) error {
	failed := false
	s.once.Do(func() { failed = true })
	if failed {
		return appfinal.ErrStorage
	}
	return s.Store.CommitResult(ctx, lease, result)
}

func disableFinalizationCandidates(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(ctx, `UPDATE runs SET next_finalization_at=clock_timestamp()+interval '1 day' WHERE status IN ('running','aggregating')`); err != nil {
		t.Fatal(err)
	}
}
func makeFinalizationDue(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID) {
	t.Helper()
	if _, err := pool.Exec(ctx, `UPDATE runs SET next_finalization_at=clock_timestamp()-interval '1 second' WHERE id=$1`, runID); err != nil {
		t.Fatal(err)
	}
}

func prepareCompletedFinalizationRun(t *testing.T, ctx context.Context, pool *pgxpool.Pool, name, verdict string) uuid.UUID {
	t.Helper()
	lease := prepareJudgeLease(t, ctx, pool, "final-"+name, 3)
	score := 100
	if verdict == "fail" {
		score = 0
	}
	service := appjudge.NewService(pgstore.NewJudgeStore(pool), pgstore.NewJudgeStore(pool), integrationJudge{verdict: verdict, score: score}, judgeIDSource{uuid.New()})
	if err := service.Handle(ctx, lease); err != nil {
		t.Fatal(err)
	}
	repairFinalizationReproducibility(t, ctx, pool, lease.RunID)
	makeFinalizationDue(t, ctx, pool, lease.RunID)
	return lease.RunID
}

func prepareTechnicalFinalizationRun(t *testing.T, ctx context.Context, pool *pgxpool.Pool) uuid.UUID {
	t.Helper()
	lease := prepareDialogueLease(t, ctx, pool, "final-technical")
	safe, _ := domain.NewSafeFailure(domain.FailureStageDialogue, "invalid_response")
	failure, _ := recovery.NewHandlerFailure(recovery.Permanent, safe)
	recoveryStore, _ := pgstore.NewTaskRecovery(pool, recovery.DefaultPolicy(), recovery.NoJitter{})
	if _, err := recoveryStore.ResolveFailure(ctx, recovery.FailureRequest{Lease: lease, Failure: failure}); err != nil {
		t.Fatal(err)
	}
	repairFinalizationReproducibility(t, ctx, pool, lease.RunID)
	makeFinalizationDue(t, ctx, pool, lease.RunID)
	return lease.RunID
}

func repairFinalizationReproducibility(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID) {
	t.Helper()
	var key, version string
	var rootBytes []byte
	if err := pool.QueryRow(ctx, `SELECT profile_key,profile_version,seed_root FROM runs WHERE id=$1`, runID).Scan(&key, &version, &rootBytes); err != nil || len(rootBytes) != 32 {
		t.Fatalf("read reproducibility root: %v", err)
	}
	var root domain.SeedRoot
	copy(root[:], rootBytes)
	rows, err := pool.Query(ctx, `SELECT id,sample_index FROM run_items WHERE run_id=$1 ORDER BY ordinal`, runID)
	if err != nil {
		t.Fatal(err)
	}
	type itemSeed struct {
		id     uuid.UUID
		sample uint64
		seed   domain.ItemSeed
	}
	var values []itemSeed
	identity := domain.ProfileIdentity{Key: domain.ProfileKey(key), Version: domain.ProfileVersion(version)}
	for rows.Next() {
		var id uuid.UUID
		var sample int64
		if err := rows.Scan(&id, &sample); err != nil || sample < 0 {
			rows.Close()
			t.Fatalf("read manifest item: %v", err)
		}
		seed, err := domain.DeriveItemSeed(root, identity, uint64(sample))
		if err != nil {
			rows.Close()
			t.Fatal(err)
		}
		values = append(values, itemSeed{id: id, sample: uint64(sample), seed: seed})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		t.Fatal(err)
	}
	rows.Close()
	entries := make([]domain.ManifestEntry, len(values))
	for index, value := range values {
		entries[index] = domain.ManifestEntry{SampleIndex: value.sample, Seed: value.seed}
		if _, err := pool.Exec(ctx, `UPDATE run_items SET item_seed=$2 WHERE id=$1`, value.id, value.seed[:]); err != nil {
			t.Fatal(err)
		}
	}
	manifest, err := domain.NewManifest(entries)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := manifest.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE runs SET manifest_hash=$2 WHERE id=$1`, runID, digest[:]); err != nil {
		t.Fatal(err)
	}
}
