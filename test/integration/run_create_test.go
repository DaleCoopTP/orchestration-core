//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	runapp "github.com/DaleCoopTP/orchestration-core/internal/application/run"
	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/httpapi"
	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/profiles"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func assertRunCreation(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	profile := profiles.SyntheticEchoProfile()
	registry, err := profiles.NewRegistry(profile)
	if err != nil {
		t.Fatalf("create profile registry: %v", err)
	}
	ids := &integrationIDs{}
	seeds := &integrationSeeds{}
	clock := integrationClock{value: time.Date(2026, 8, 11, 13, 0, 0, 0, time.UTC)}
	newServiceWithStore := func(store runapp.Store) *runapp.Service {
		return runapp.NewService(registry, store, ids, seeds, clock)
	}
	newService := func() *runapp.Service {
		return newServiceWithStore(pgstore.NewRunCreator(pool))
	}
	newContendedService := func(barrier *createBarrier) *runapp.Service {
		return newServiceWithStore(&barrierStore{delegate: pgstore.NewRunCreator(pool), barrier: barrier})
	}
	command := func(key string, count int) runapp.CreateCommand {
		return runapp.CreateCommand{IdempotencyKey: key, Profile: profile.Identity(), SampleCount: count}
	}

	for _, sampleCount := range []int{1, 3} {
		key := fmt.Sprintf("shape-key-%d", sampleCount)
		result, createErr := newService().Create(ctx, command(key, sampleCount))
		if createErr != nil {
			t.Fatalf("create graph with %d samples: %v", sampleCount, createErr)
		}
		assertPersistedGraph(t, ctx, pool, result.RunID, profile, sampleCount, clock.value)
	}

	replayCommand := command("stable-replay-key", 2)
	first, err := newService().Create(ctx, replayCommand)
	if err != nil {
		t.Fatalf("create replay source: %v", err)
	}
	var firstSeed []byte
	var firstSnapshot []byte
	if err := pool.QueryRow(ctx, "SELECT seed_root, profile_snapshot FROM runs WHERE id = $1", first.RunID).Scan(&firstSeed, &firstSnapshot); err != nil {
		t.Fatalf("read replay source: %v", err)
	}
	replay, err := newService().Create(ctx, replayCommand)
	if err != nil {
		t.Fatalf("replay create: %v", err)
	}
	if replay.RunID != first.RunID || !replay.Replayed {
		t.Fatalf("replay result = %+v, first = %+v", replay, first)
	}
	var replaySeed []byte
	var replaySnapshot []byte
	if err := pool.QueryRow(ctx, "SELECT seed_root, profile_snapshot FROM runs WHERE id = $1", replay.RunID).Scan(&replaySeed, &replaySnapshot); err != nil {
		t.Fatalf("read replayed run: %v", err)
	}
	if string(replaySeed) != string(firstSeed) || string(replaySnapshot) != string(firstSnapshot) {
		t.Fatal("replay replaced persisted seed or profile snapshot")
	}
	changed := replayCommand
	changed.SampleCount++
	if _, err := newService().Create(ctx, changed); !errors.Is(err, runapp.ErrIdempotencyConflict) {
		t.Fatalf("changed-command replay error = %v, want conflict", err)
	}

	firstIndependent, err := newService().Create(ctx, command("independent-key-a", 1))
	if err != nil {
		t.Fatalf("create first independent run: %v", err)
	}
	secondIndependent, err := newService().Create(ctx, command("independent-key-b", 1))
	if err != nil {
		t.Fatalf("create second independent run: %v", err)
	}
	if firstIndependent.RunID == secondIndependent.RunID {
		t.Fatal("different idempotency keys returned the same run")
	}

	assertConcurrentSameCommand(t, ctx, newContendedService, command("concurrent-same-key", 2), pool)
	assertConcurrentDifferentCommands(t, ctx, newContendedService, command("concurrent-diff-key", 1), command("concurrent-diff-key", 3), pool)
	assertCreateRollback(t, ctx, pool, registry, seeds, clock, profile)
	assertAuthenticatedAPIFlow(t, ctx, pool, registry, profile)
}

func assertAuthenticatedAPIFlow(t *testing.T, ctx context.Context, pool *pgxpool.Pool, registry *profiles.Registry, profile domain.RunProfile) {
	t.Helper()
	service := runapp.NewService(registry, pgstore.NewRunCreator(pool), &integrationIDs{offset: 2_000_000}, &integrationSeeds{}, integrationClock{value: time.Date(2026, 8, 11, 14, 0, 0, 0, time.UTC)})
	handler := httpapi.New("0123456789abcdef0123456789abcdef", service, pgstore.NewRunReader(pool), httpapi.UUIDRequestIDs{})
	createRequest := httptest.NewRequest(http.MethodPost, "/v1/runs", strings.NewReader(`{"profile":{"key":"synthetic-echo","version":"1"},"sample_count":1}`)).WithContext(ctx)
	createRequest.Header.Set("X-API-Key", "0123456789abcdef0123456789abcdef")
	createRequest.Header.Set("Idempotency-Key", "http-flow-key")
	createRequest.Header.Set("Content-Type", "application/json")
	createResponse := httptest.NewRecorder()
	handler.ServeHTTP(createResponse, createRequest)
	if createResponse.Code != http.StatusAccepted {
		t.Fatalf("HTTP create status = %d body = %s", createResponse.Code, createResponse.Body.String())
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(createResponse.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode HTTP create response: %v", err)
	}
	statusRequest := httptest.NewRequest(http.MethodGet, "/v1/runs/"+created.ID, nil).WithContext(ctx)
	statusRequest.Header.Set("X-API-Key", "0123456789abcdef0123456789abcdef")
	statusResponse := httptest.NewRecorder()
	handler.ServeHTTP(statusResponse, statusRequest)
	if statusResponse.Code != http.StatusOK || !strings.Contains(statusResponse.Body.String(), `"sample_count":1`) {
		t.Fatalf("HTTP status response = %d body = %s", statusResponse.Code, statusResponse.Body.String())
	}
}

func assertPersistedGraph(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	runID uuid.UUID,
	profile domain.RunProfile,
	sampleCount int,
	nextAttemptAt time.Time,
) {
	t.Helper()
	var status string
	var profileKey string
	var profileVersion string
	var snapshotBytes []byte
	var seedBytes []byte
	var manifestBytes []byte
	var createdAt time.Time
	var startedAt time.Time
	if err := pool.QueryRow(ctx, `
		SELECT status, profile_key, profile_version, profile_snapshot, seed_root,
			manifest_hash, created_at, started_at
		FROM runs WHERE id = $1
	`, runID).Scan(&status, &profileKey, &profileVersion, &snapshotBytes, &seedBytes, &manifestBytes, &createdAt, &startedAt); err != nil {
		t.Fatalf("read persisted run: %v", err)
	}
	if status != "running" || profileKey != string(profile.Identity().Key) || profileVersion != string(profile.Identity().Version) {
		t.Fatalf("persisted run identity/status = %q %q/%q", status, profileKey, profileVersion)
	}
	if !createdAt.Equal(startedAt) {
		t.Fatalf("created_at = %v, started_at = %v", createdAt, startedAt)
	}
	var snapshot profiles.Snapshot
	if err := json.Unmarshal(snapshotBytes, &snapshot); err != nil {
		t.Fatalf("decode profile snapshot: %v", err)
	}
	if snapshot.SchemaVersion != profiles.SnapshotSchemaVersion || snapshot.Identity.Key != profileKey || snapshot.Identity.Version != profileVersion {
		t.Fatalf("persisted profile snapshot = %+v", snapshot)
	}
	var root domain.SeedRoot
	copy(root[:], seedBytes)
	entries := make([]domain.ManifestEntry, 0, sampleCount)
	rows, err := pool.Query(ctx, `
		SELECT ordinal, sample_index, item_seed, status
		FROM run_items WHERE run_id = $1 ORDER BY ordinal
	`, runID)
	if err != nil {
		t.Fatalf("read run items: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var ordinal uint64
		var sampleIndex uint64
		var seedBytes []byte
		var itemStatus string
		if err := rows.Scan(&ordinal, &sampleIndex, &seedBytes, &itemStatus); err != nil {
			t.Fatalf("scan run item: %v", err)
		}
		if ordinal != uint64(len(entries)) || sampleIndex != ordinal || itemStatus != "pending" {
			t.Fatalf("item shape = ordinal %d sample %d status %q", ordinal, sampleIndex, itemStatus)
		}
		var seed domain.ItemSeed
		copy(seed[:], seedBytes)
		wantSeed, err := domain.DeriveItemSeed(root, profile.Identity(), sampleIndex)
		if err != nil {
			t.Fatalf("derive persisted item seed: %v", err)
		}
		if seed != wantSeed {
			t.Fatalf("item %d seed = %x, want %x", ordinal, seed, wantSeed)
		}
		entries = append(entries, domain.ManifestEntry{SampleIndex: sampleIndex, Seed: seed})
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate run items: %v", err)
	}
	if len(entries) != sampleCount {
		t.Fatalf("item count = %d, want %d", len(entries), sampleCount)
	}
	manifest, err := domain.NewManifest(entries)
	if err != nil {
		t.Fatalf("rebuild manifest: %v", err)
	}
	wantManifest, err := manifest.Digest()
	if err != nil {
		t.Fatalf("digest rebuilt manifest: %v", err)
	}
	if string(manifestBytes) != string(wantManifest[:]) {
		t.Fatalf("manifest digest = %x, want %x", manifestBytes, wantManifest)
	}
	var dialogueTasks int
	var judgeTasks int
	var invalidInitialTasks int
	if err := pool.QueryRow(ctx, `
		SELECT
			count(*) FILTER (WHERE kind = 'dialogue'),
			count(*) FILTER (WHERE kind = 'judge'),
			count(*) FILTER (
				WHERE status <> 'pending' OR attempts <> 0 OR max_attempts <> 3 OR lease_token <> 0
				   OR next_attempt_at <> $2 OR dialogue_id IS NOT NULL
			)
		FROM tasks WHERE run_id = $1
	`, runID, nextAttemptAt).Scan(&dialogueTasks, &judgeTasks, &invalidInitialTasks); err != nil {
		t.Fatalf("read initial tasks: %v", err)
	}
	if dialogueTasks != sampleCount || judgeTasks != 0 || invalidInitialTasks != 0 {
		t.Fatalf("task shape = dialogue %d judge %d invalid %d", dialogueTasks, judgeTasks, invalidInitialTasks)
	}
}

func assertConcurrentSameCommand(
	t *testing.T,
	ctx context.Context,
	newService func(*createBarrier) *runapp.Service,
	command runapp.CreateCommand,
	pool *pgxpool.Pool,
) {
	t.Helper()
	barrier := newCreateBarrier(2)
	start := make(chan struct{})
	type outcome struct {
		result runapp.CreateResult
		err    error
	}
	outcomes := make(chan outcome, 2)
	for range 2 {
		go func() {
			<-start
			result, err := newService(barrier).Create(ctx, command)
			outcomes <- outcome{result: result, err: err}
		}()
	}
	close(start)
	releaseContendedCreates(t, ctx, pool, barrier)
	first := <-outcomes
	second := <-outcomes
	if first.err != nil || second.err != nil || first.result.RunID != second.result.RunID || first.result.Replayed == second.result.Replayed {
		t.Fatalf("same-command outcomes = %+v, %+v", first, second)
	}
	assertSingleGraphForKey(t, ctx, pool, command.IdempotencyKey, 1, command.SampleCount, command.SampleCount)
}

func assertConcurrentDifferentCommands(
	t *testing.T,
	ctx context.Context,
	newService func(*createBarrier) *runapp.Service,
	firstCommand runapp.CreateCommand,
	secondCommand runapp.CreateCommand,
	pool *pgxpool.Pool,
) {
	t.Helper()
	barrier := newCreateBarrier(2)
	start := make(chan struct{})
	errorsChannel := make(chan error, 2)
	for _, command := range []runapp.CreateCommand{firstCommand, secondCommand} {
		command := command
		go func() {
			<-start
			_, err := newService(barrier).Create(ctx, command)
			errorsChannel <- err
		}()
	}
	close(start)
	releaseContendedCreates(t, ctx, pool, barrier)
	firstErr := <-errorsChannel
	secondErr := <-errorsChannel
	conflicts := 0
	successes := 0
	for _, err := range []error{firstErr, secondErr} {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, runapp.ErrIdempotencyConflict):
			conflicts++
		default:
			t.Fatalf("different-command outcome error = %v", err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("different-command outcomes = success %d conflict %d", successes, conflicts)
	}
	var itemCount int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM run_items
		WHERE run_id = (SELECT id FROM runs WHERE idempotency_key = $1)
	`, firstCommand.IdempotencyKey).Scan(&itemCount); err != nil {
		t.Fatalf("count winning graph items: %v", err)
	}
	if itemCount != firstCommand.SampleCount && itemCount != secondCommand.SampleCount {
		t.Fatalf("winning item count = %d", itemCount)
	}
	assertSingleGraphForKey(t, ctx, pool, firstCommand.IdempotencyKey, 1, itemCount, itemCount)
}

func releaseContendedCreates(t *testing.T, ctx context.Context, pool *pgxpool.Pool, barrier *createBarrier) {
	t.Helper()
	for index := 0; index < barrier.participants; index++ {
		select {
		case <-barrier.reached:
		case <-ctx.Done():
			t.Fatalf("wait for create barrier: %v", ctx.Err())
		}
	}
	lockTx, err := pool.Begin(ctx)
	if err != nil {
		close(barrier.release)
		t.Fatalf("begin contention lock: %v", err)
	}
	defer func() { _ = lockTx.Rollback(ctx) }()
	if _, err := lockTx.Exec(ctx, "LOCK TABLE runs IN ACCESS EXCLUSIVE MODE"); err != nil {
		close(barrier.release)
		t.Fatalf("lock runs for contention: %v", err)
	}
	close(barrier.release)

	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		var waiting int
		if err := pool.QueryRow(waitCtx, `
			SELECT count(*)
			FROM pg_locks
			WHERE relation = 'runs'::regclass
			  AND mode = 'RowExclusiveLock'
			  AND NOT granted
		`).Scan(&waiting); err != nil {
			t.Fatalf("inspect create contention: %v", err)
		}
		if waiting == barrier.participants {
			break
		}
		select {
		case <-waitCtx.Done():
			t.Fatalf("create contenders waiting = %d, want %d", waiting, barrier.participants)
		default:
		}
	}
	if err := lockTx.Commit(ctx); err != nil {
		t.Fatalf("release contention lock: %v", err)
	}
}

func assertCreateRollback(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	registry *profiles.Registry,
	seeds runapp.SeedSource,
	clock runapp.Clock,
	profile domain.RunProfile,
) {
	t.Helper()
	duplicate := uuid.MustParse("018f0000-0000-7000-8000-000000900003")
	badIDs := &sequenceIDs{values: []uuid.UUID{
		uuid.MustParse("018f0000-0000-7000-8000-000000900001"),
		uuid.MustParse("018f0000-0000-7000-8000-000000900002"), duplicate,
		uuid.MustParse("018f0000-0000-7000-8000-000000900004"), duplicate,
	}}
	command := runapp.CreateCommand{IdempotencyKey: "rollback-create-key", Profile: profile.Identity(), SampleCount: 2}
	service := runapp.NewService(registry, pgstore.NewRunCreator(pool), badIDs, seeds, clock)
	if _, err := service.Create(ctx, command); err == nil {
		t.Fatal("forced mid-graph create unexpectedly succeeded")
	}
	assertSingleGraphForKey(t, ctx, pool, command.IdempotencyKey, 0, 0, 0)

	retry := runapp.NewService(registry, pgstore.NewRunCreator(pool), &integrationIDs{offset: 950000}, seeds, clock)
	result, err := retry.Create(ctx, command)
	if err != nil {
		t.Fatalf("retry after rollback: %v", err)
	}
	if result.Replayed {
		t.Fatal("retry after rollback was reported as replay")
	}
	assertSingleGraphForKey(t, ctx, pool, command.IdempotencyKey, 1, 2, 2)
}

func assertSingleGraphForKey(t *testing.T, ctx context.Context, pool *pgxpool.Pool, key string, runs, items, tasks int) {
	t.Helper()
	var gotRuns int
	var gotItems int
	var gotTasks int
	if err := pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM runs WHERE idempotency_key = $1),
			(SELECT count(*) FROM run_items WHERE run_id IN (SELECT id FROM runs WHERE idempotency_key = $1)),
			(SELECT count(*) FROM tasks WHERE run_id IN (SELECT id FROM runs WHERE idempotency_key = $1))
	`, key).Scan(&gotRuns, &gotItems, &gotTasks); err != nil {
		t.Fatalf("count graph for key: %v", err)
	}
	if gotRuns != runs || gotItems != items || gotTasks != tasks {
		t.Fatalf("graph counts = runs %d items %d tasks %d, want %d/%d/%d", gotRuns, gotItems, gotTasks, runs, items, tasks)
	}
}

type integrationIDs struct {
	offset uint64
	next   atomic.Uint64
}

func (s *integrationIDs) NewID() (uuid.UUID, error) {
	value := s.offset + s.next.Add(1)
	return uuid.MustParse(fmt.Sprintf("018f0000-0000-7000-8000-%012d", value)), nil
}

type integrationSeeds struct {
	next atomic.Uint32
}

func (s *integrationSeeds) NewSeed() (domain.SeedRoot, error) {
	value := byte(s.next.Add(1))
	var seed domain.SeedRoot
	for index := range seed {
		seed[index] = value
	}
	return seed, nil
}

type integrationClock struct {
	value time.Time
}

func (c integrationClock) Now() time.Time { return c.value }

type sequenceIDs struct {
	values []uuid.UUID
	next   int
}

type createBarrier struct {
	participants int
	reached      chan struct{}
	release      chan struct{}
}

func newCreateBarrier(participants int) *createBarrier {
	return &createBarrier{
		participants: participants,
		reached:      make(chan struct{}, participants),
		release:      make(chan struct{}),
	}
}

type barrierStore struct {
	delegate runapp.Store
	barrier  *createBarrier
}

func (s *barrierStore) Lookup(ctx context.Context, key string, hash [32]byte) (runapp.CreateResult, bool, error) {
	return s.delegate.Lookup(ctx, key, hash)
}

func (s *barrierStore) CreateGraph(ctx context.Context, graph runapp.Graph) (runapp.CreateResult, error) {
	s.barrier.reached <- struct{}{}
	select {
	case <-s.barrier.release:
	case <-ctx.Done():
		return runapp.CreateResult{}, ctx.Err()
	}
	return s.delegate.CreateGraph(ctx, graph)
}

func (s *sequenceIDs) NewID() (uuid.UUID, error) {
	value := s.values[s.next]
	s.next++
	return value, nil
}
