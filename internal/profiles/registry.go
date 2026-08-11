package profiles

import (
	"errors"
	"sync"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
)

var (
	ErrDuplicateProfile = errors.New("duplicate profile identity")
	ErrProfileNotFound  = errors.New("profile not found")
)

type Registry struct {
	profiles map[domain.ProfileIdentity]domain.RunProfile
	mu       sync.RWMutex
}

func NewRegistry(values ...domain.RunProfile) (*Registry, error) {
	registry := &Registry{profiles: make(map[domain.ProfileIdentity]domain.RunProfile, len(values))}
	for _, profile := range values {
		if err := profile.Validate(); err != nil {
			return nil, err
		}
		identity := profile.Identity()
		if _, exists := registry.profiles[identity]; exists {
			return nil, ErrDuplicateProfile
		}
		registry.profiles[identity] = profile
	}
	return registry, nil
}

func (r *Registry) Resolve(identity domain.ProfileIdentity) (domain.RunProfile, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	profile, exists := r.profiles[identity]
	if !exists {
		return domain.RunProfile{}, ErrProfileNotFound
	}
	return profile, nil
}
