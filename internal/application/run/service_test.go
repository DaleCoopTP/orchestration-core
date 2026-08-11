package run

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/profiles"
	"github.com/google/uuid"
)

func TestCreateRejectsInvalidCommandBeforeDependencies(t *testing.T) {
	tests := []CreateCommand{
		{IdempotencyKey: "short", Profile: validIdentity(), SampleCount: 1},
		{IdempotencyKey: "invalid key", Profile: validIdentity(), SampleCount: 1},
		{IdempotencyKey: "abcdefgh", Profile: validIdentity(), SampleCount: 0},
		{IdempotencyKey: "abcdefgh", Profile: validIdentity(), SampleCount: 101},
		{IdempotencyKey: "abcdefgh", Profile: domain.ProfileIdentity{}, SampleCount: 1},
	}
	for index, command := range tests {
		t.Run(fmt.Sprintf("case-%d", index), func(t *testing.T) {
			dependencies := newSpies()
			service := NewService(dependencies.resolver, dependencies.store, dependencies.ids, dependencies.seeds, dependencies.clock)
			_, err := service.Create(context.Background(), command)
			if !errors.Is(err, ErrInvalidCommand) {
				t.Fatalf("Create() error = %v, want invalid command", err)
			}
			dependencies.assertCounts(t, counts{})
		})
	}
}

func TestCreateMissingOrInvalidProfileAvoidsGenerationAndTransaction(t *testing.T) {
	t.Run("missing", func(t *testing.T) {
		dependencies := newSpies()
		dependencies.resolver.err = profiles.ErrProfileNotFound
		service := NewService(dependencies.resolver, dependencies.store, dependencies.ids, dependencies.seeds, dependencies.clock)
		_, err := service.Create(context.Background(), validCommand())
		if !errors.Is(err, ErrProfileNotFound) {
			t.Fatalf("Create() error = %v, want profile not found", err)
		}
		dependencies.assertCounts(t, counts{profile: 1})
	})

	t.Run("invalid", func(t *testing.T) {
		dependencies := newSpies()
		dependencies.resolver.profile = domain.RunProfile{}
		service := NewService(dependencies.resolver, dependencies.store, dependencies.ids, dependencies.seeds, dependencies.clock)
		_, err := service.Create(context.Background(), validCommand())
		if !errors.Is(err, ErrInvalidProfile) {
			t.Fatalf("Create() error = %v, want invalid profile", err)
		}
		dependencies.assertCounts(t, counts{profile: 1})
	})
}

func TestCreateMaterializesDeterministicGraph(t *testing.T) {
	dependencies := newSpies()
	service := NewService(dependencies.resolver, dependencies.store, dependencies.ids, dependencies.seeds, dependencies.clock)
	command := validCommand()
	command.SampleCount = 3
	result, err := service.Create(context.Background(), command)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	graph := dependencies.store.graph
	if result.RunID != graph.RunID || result.Replayed {
		t.Fatalf("Create() result = %+v, graph run ID = %s", result, graph.RunID)
	}
	if len(graph.Items) != 3 || graph.ProfileIdentity != command.Profile || len(graph.ProfileSnapshot) == 0 {
		t.Fatalf("CreateGraph() graph = %+v", graph)
	}
	for index, item := range graph.Items {
		wantSeed, deriveErr := domain.DeriveItemSeed(dependencies.seeds.seed, command.Profile, uint64(index))
		if deriveErr != nil {
			t.Fatalf("DeriveItemSeed(%d) error = %v", index, deriveErr)
		}
		if item.Ordinal != uint64(index) || item.SampleIndex != uint64(index) || item.Seed != wantSeed {
			t.Fatalf("item[%d] = %+v", index, item)
		}
		if !item.NextAttemptAt.Equal(dependencies.clock.now) {
			t.Fatalf("item[%d] next attempt = %v", index, item.NextAttemptAt)
		}
	}
	manifestEntries := make([]domain.ManifestEntry, len(graph.Items))
	for i, item := range graph.Items {
		manifestEntries[i] = domain.ManifestEntry{SampleIndex: item.SampleIndex, Seed: item.Seed}
	}
	manifest, manifestErr := domain.NewManifest(manifestEntries)
	if manifestErr != nil {
		t.Fatalf("NewManifest() error = %v", manifestErr)
	}
	wantDigest, digestErr := manifest.Digest()
	if digestErr != nil {
		t.Fatalf("Manifest.Digest() error = %v", digestErr)
	}
	if graph.ManifestHash != wantDigest {
		t.Fatalf("manifest digest = %x, want %x", graph.ManifestHash, wantDigest)
	}
	dependencies.assertCounts(t, counts{profile: 1, lookup: 1, clock: 1, seed: 1, id: 7, store: 1})
}

func TestCreateUsesSuppliedSeedWithoutSeedSource(t *testing.T) {
	dependencies := newSpies()
	seedBytes := make([]byte, 32)
	for index := range seedBytes {
		seedBytes[index] = byte(index)
	}
	seed, err := SuppliedSeed(seedBytes)
	if err != nil {
		t.Fatalf("SuppliedSeed() error = %v", err)
	}
	command := validCommand()
	command.Seed = seed
	service := NewService(dependencies.resolver, dependencies.store, dependencies.ids, dependencies.seeds, dependencies.clock)
	if _, err := service.Create(context.Background(), command); err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if dependencies.store.graph.SeedRoot != domain.SeedRoot(seedBytes) {
		t.Fatalf("stored seed = %x, want %x", dependencies.store.graph.SeedRoot, seedBytes)
	}
	dependencies.assertCounts(t, counts{profile: 1, lookup: 1, clock: 1, id: 3, store: 1})
}

func TestCreateReplayAvoidsMaterializationDependencies(t *testing.T) {
	dependencies := newSpies()
	want := CreateResult{RunID: uuid.MustParse("018f0000-0000-7000-8000-000000777777"), Replayed: true}
	dependencies.store.lookupResult = want
	dependencies.store.lookupFound = true
	service := NewService(dependencies.resolver, dependencies.store, dependencies.ids, dependencies.seeds, dependencies.clock)
	got, err := service.Create(context.Background(), validCommand())
	if err != nil {
		t.Fatalf("Create() replay error = %v", err)
	}
	if got != want {
		t.Fatalf("Create() replay = %+v, want %+v", got, want)
	}
	dependencies.assertCounts(t, counts{profile: 1, lookup: 1})
}

func TestCreateMapsStoreConflict(t *testing.T) {
	dependencies := newSpies()
	dependencies.store.err = ErrIdempotencyConflict
	service := NewService(dependencies.resolver, dependencies.store, dependencies.ids, dependencies.seeds, dependencies.clock)
	_, err := service.Create(context.Background(), validCommand())
	var typed *Error
	if !errors.As(err, &typed) || typed.Kind() != ErrorIdempotencyConflict || !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("Create() error = %v, want typed conflict", err)
	}
}

func validIdentity() domain.ProfileIdentity { return profiles.SyntheticEchoProfile().Identity() }

func validCommand() CreateCommand {
	return CreateCommand{IdempotencyKey: "request-key-1", Profile: validIdentity(), SampleCount: 1}
}

type counts struct {
	profile int
	lookup  int
	clock   int
	seed    int
	id      int
	store   int
}

type spies struct {
	resolver *spyResolver
	store    *spyStore
	ids      *spyIDs
	seeds    *spySeeds
	clock    *spyClock
}

func newSpies() *spies {
	counter := &counts{}
	seed := domain.SeedRoot{}
	for index := range seed {
		seed[index] = byte(index + 1)
	}
	return &spies{
		resolver: &spyResolver{counter: counter, profile: profiles.SyntheticEchoProfile()},
		store:    &spyStore{counter: counter},
		ids:      &spyIDs{counter: counter},
		seeds:    &spySeeds{counter: counter, seed: seed},
		clock:    &spyClock{counter: counter, now: time.Date(2026, 8, 11, 12, 0, 0, 0, time.UTC)},
	}
}

func (s *spies) assertCounts(t *testing.T, want counts) {
	t.Helper()
	got := *s.resolver.counter
	if got != want {
		t.Fatalf("dependency counts = %+v, want %+v", got, want)
	}
}

type spyResolver struct {
	counter *counts
	profile domain.RunProfile
	err     error
}

func (s *spyResolver) Resolve(domain.ProfileIdentity) (domain.RunProfile, error) {
	s.counter.profile++
	return s.profile, s.err
}

type spyStore struct {
	counter      *counts
	graph        Graph
	lookupResult CreateResult
	lookupFound  bool
	lookupErr    error
	err          error
}

func (s *spyStore) Lookup(context.Context, string, [32]byte) (CreateResult, bool, error) {
	s.counter.lookup++
	return s.lookupResult, s.lookupFound, s.lookupErr
}

func (s *spyStore) CreateGraph(_ context.Context, graph Graph) (CreateResult, error) {
	s.counter.store++
	s.graph = graph
	return CreateResult{RunID: graph.RunID}, s.err
}

type spyIDs struct {
	counter *counts
	next    int
}

func (s *spyIDs) NewID() (uuid.UUID, error) {
	s.counter.id++
	s.next++
	return uuid.MustParse(fmt.Sprintf("018f0000-0000-7000-8000-%012d", s.next)), nil
}

type spySeeds struct {
	counter *counts
	seed    domain.SeedRoot
}

func (s *spySeeds) NewSeed() (domain.SeedRoot, error) {
	s.counter.seed++
	return s.seed, nil
}

type spyClock struct {
	counter *counts
	now     time.Time
}

func (s *spyClock) Now() time.Time {
	s.counter.clock++
	return s.now
}
