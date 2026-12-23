package run

import (
	"context"
	"errors"
	"testing"
)

type backlog struct {
	pending int
	err     error
}

func (b backlog) PendingTasks(context.Context, int) (int, error) { return b.pending, b.err }

func TestCreateRejectsWorkOverTheBacklogLimit(t *testing.T) {
	broken := errors.New("database down")
	for name, test := range map[string]struct {
		backlog backlog
		samples int
		limit   int
		want    error
	}{
		"fits":                       {backlog{pending: 90}, 10, 100, nil},
		"over":                       {backlog{pending: 91}, 10, 100, ErrOverloaded},
		"empty queue takes any size": {backlog{}, 50, 10, nil},
		"unlimited":                  {backlog{pending: 1_000_000}, 10, 0, nil},
		"unknown backlog":            {backlog{err: broken}, 10, 100, broken},
	} {
		t.Run(name, func(t *testing.T) {
			dependencies := newSpies()
			service := NewService(dependencies.resolver, dependencies.store, dependencies.ids, dependencies.seeds)
			service.LimitBacklog(test.backlog, test.limit)
			command := validCommand()
			command.SampleCount = test.samples
			if _, err := service.Create(context.Background(), command); !errors.Is(err, test.want) {
				t.Fatalf("Create() = %v, want %v", err, test.want)
			}
		})
	}
}
