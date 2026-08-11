package worker

import (
	"context"
	"errors"
	"sync"
)

var ErrInvalidRole = errors.New("invalid worker role")

type Role string

const (
	RoleDialogue    Role = "dialogue"
	RoleJudge       Role = "judge"
	RoleMaintenance Role = "maintenance"
	RoleAll         Role = "all"
)

func ParseRole(value string) (Role, error) {
	role := Role(value)
	switch role {
	case RoleDialogue, RoleJudge, RoleMaintenance, RoleAll:
		return role, nil
	default:
		return "", ErrInvalidRole
	}
}

type Supervisor interface {
	Run(context.Context) error
}

type Components struct {
	Dialogue    Supervisor
	Judge       Supervisor
	Maintenance Supervisor
}

type compositeSupervisor struct{ supervisors []Supervisor }

func Composite(supervisors ...Supervisor) (Supervisor, error) {
	if len(supervisors) == 0 {
		return nil, ErrInvalidRole
	}
	for _, supervisor := range supervisors {
		if supervisor == nil {
			return nil, ErrInvalidRole
		}
	}
	return compositeSupervisor{supervisors: append([]Supervisor(nil), supervisors...)}, nil
}

func (c compositeSupervisor) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, len(c.supervisors))
	var group sync.WaitGroup
	for _, supervisor := range c.supervisors {
		supervisor := supervisor
		group.Add(1)
		go func() { defer group.Done(); results <- supervisor.Run(runCtx) }()
	}
	first := <-results
	cancel()
	for index := 1; index < len(c.supervisors); index++ {
		if err := <-results; first == nil && err != nil {
			first = err
		}
	}
	group.Wait()
	return first
}

func Select(role Role, components Components) ([]Supervisor, error) {
	var selected []Supervisor
	switch role {
	case RoleDialogue:
		selected = []Supervisor{components.Dialogue}
	case RoleJudge:
		selected = []Supervisor{components.Judge}
	case RoleMaintenance:
		selected = []Supervisor{components.Maintenance}
	case RoleAll:
		selected = []Supervisor{components.Dialogue, components.Judge, components.Maintenance}
	default:
		return nil, ErrInvalidRole
	}
	for _, supervisor := range selected {
		if supervisor == nil {
			return nil, ErrInvalidRole
		}
	}
	return selected, nil
}

func RunRole(ctx context.Context, role Role, components Components) error {
	selected, err := Select(role, components)
	if err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, len(selected))
	var group sync.WaitGroup
	for _, supervisor := range selected {
		supervisor := supervisor
		group.Add(1)
		go func() {
			defer group.Done()
			results <- supervisor.Run(runCtx)
		}()
	}
	var first error
	for index := range selected {
		if current := <-results; current != nil && first == nil {
			first = current
		}
		if index == 0 {
			cancel()
		}
	}
	group.Wait()
	return first
}
