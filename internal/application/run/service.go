package run

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/profiles"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/google/uuid"
)

type ProfileResolver interface {
	Resolve(domain.ProfileIdentity) (domain.RunProfile, error)
}

type IDSource interface {
	NewID() (uuid.UUID, error)
}

type SeedSource interface {
	NewSeed() (domain.SeedRoot, error)
}

type Clock interface {
	Now() time.Time
}

type Store interface {
	Lookup(context.Context, string, [32]byte) (CreateResult, bool, error)
	CreateGraph(context.Context, Graph) (CreateResult, error)
}

type Graph struct {
	RunID            uuid.UUID
	IdempotencyKey   string
	RequestHash      [32]byte
	ProfileIdentity  domain.ProfileIdentity
	ProfileSnapshot  []byte
	SeedRoot         domain.SeedRoot
	ManifestHash     domain.Digest
	NextFinalization time.Time
	Items            []GraphItem
}

type GraphItem struct {
	ItemID        uuid.UUID
	TaskID        uuid.UUID
	Ordinal       uint64
	SampleIndex   uint64
	Seed          domain.ItemSeed
	MaxAttempts   int
	NextAttemptAt time.Time
}

type CreateResult struct {
	RunID    uuid.UUID
	Replayed bool
}

type Service struct {
	profiles ProfileResolver
	store    Store
	ids      IDSource
	seeds    SeedSource
	clock    Clock
}

func NewService(profileResolver ProfileResolver, store Store, ids IDSource, seeds SeedSource, clock Clock) *Service {
	return &Service{profiles: profileResolver, store: store, ids: ids, seeds: seeds, clock: clock}
}

func (s *Service) Create(ctx context.Context, command CreateCommand) (CreateResult, error) {
	if err := command.Validate(); err != nil {
		return CreateResult{}, err
	}
	profile, err := s.profiles.Resolve(command.Profile)
	if err != nil {
		if errors.Is(err, profiles.ErrProfileNotFound) {
			return CreateResult{}, typedError(ErrorProfileNotFound)
		}
		return CreateResult{}, fmt.Errorf("resolve run profile: %w", err)
	}
	if err := profile.Validate(); err != nil || profile.Identity() != command.Profile {
		return CreateResult{}, typedError(ErrorInvalidProfile)
	}
	snapshot, err := profiles.MarshalSnapshot(profile)
	if err != nil {
		return CreateResult{}, typedError(ErrorInvalidProfile)
	}
	fingerprint, err := Fingerprint(command)
	if err != nil {
		return CreateResult{}, err
	}
	existing, found, err := s.store.Lookup(ctx, command.IdempotencyKey, fingerprint)
	if errors.Is(err, ErrIdempotencyConflict) {
		return CreateResult{}, typedError(ErrorIdempotencyConflict)
	}
	if err != nil {
		return CreateResult{}, err
	}
	if found {
		return existing, nil
	}

	seedRoot, supplied := command.Seed.Root()
	if !supplied {
		seedRoot, err = s.seeds.NewSeed()
		if err != nil {
			return CreateResult{}, fmt.Errorf("generate seed root: %w", err)
		}
	}
	entries := make([]domain.ManifestEntry, command.SampleCount)
	for index := range entries {
		seed, deriveErr := domain.DeriveItemSeed(seedRoot, command.Profile, uint64(index))
		if deriveErr != nil {
			return CreateResult{}, fmt.Errorf("derive item seed: %w", deriveErr)
		}
		entries[index] = domain.ManifestEntry{SampleIndex: uint64(index), Seed: seed}
	}
	manifest, err := domain.NewManifest(entries)
	if err != nil {
		return CreateResult{}, fmt.Errorf("create manifest: %w", err)
	}
	manifestHash, err := manifest.Digest()
	if err != nil {
		return CreateResult{}, fmt.Errorf("digest manifest: %w", err)
	}

	now := s.clock.Now()
	runID, err := s.ids.NewID()
	if err != nil {
		return CreateResult{}, fmt.Errorf("generate run ID: %w", err)
	}
	items := make([]GraphItem, command.SampleCount)
	for index, entry := range entries {
		itemID, idErr := s.ids.NewID()
		if idErr != nil {
			return CreateResult{}, fmt.Errorf("generate item ID: %w", idErr)
		}
		taskID, idErr := s.ids.NewID()
		if idErr != nil {
			return CreateResult{}, fmt.Errorf("generate task ID: %w", idErr)
		}
		items[index] = GraphItem{
			ItemID: itemID, TaskID: taskID, Ordinal: uint64(index), SampleIndex: entry.SampleIndex,
			Seed: entry.Seed, MaxAttempts: queue.DefaultMaxAttempts, NextAttemptAt: now,
		}
	}
	result, err := s.store.CreateGraph(ctx, Graph{
		RunID: runID, IdempotencyKey: command.IdempotencyKey, RequestHash: fingerprint,
		ProfileIdentity: command.Profile, ProfileSnapshot: snapshot, SeedRoot: seedRoot,
		ManifestHash: manifestHash, NextFinalization: now, Items: items,
	})
	if errors.Is(err, ErrIdempotencyConflict) {
		return CreateResult{}, typedError(ErrorIdempotencyConflict)
	}
	return result, err
}

type UUIDv7Source struct{}

func (UUIDv7Source) NewID() (uuid.UUID, error) { return uuid.NewV7() }

type RandomSeedSource struct{}

func (RandomSeedSource) NewSeed() (domain.SeedRoot, error) {
	var root domain.SeedRoot
	_, err := rand.Read(root[:])
	return root, err
}

type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now() }
