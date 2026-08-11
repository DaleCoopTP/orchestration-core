package worker

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestParseRoleRejectsMissingAndUnknown(t *testing.T) {
	for _, value := range []string{"", "worker", "Dialogue"} {
		if _, err := ParseRole(value); !errors.Is(err, ErrInvalidRole) {
			t.Fatalf("ParseRole(%q) error = %v", value, err)
		}
	}
}

func TestRoleCompositionIsolation(t *testing.T) {
	for _, test := range []struct {
		role Role
		want map[string]int
	}{
		{RoleDialogue, map[string]int{"dialogue": 1}},
		{RoleJudge, map[string]int{"judge": 1}},
		{RoleMaintenance, map[string]int{"maintenance": 1}},
		{RoleAll, map[string]int{"dialogue": 1, "judge": 1, "maintenance": 1}},
	} {
		counts := &roleCounts{values: map[string]int{}}
		components := Components{
			Dialogue: roleSupervisor{"dialogue", counts}, Judge: roleSupervisor{"judge", counts},
			Maintenance: roleSupervisor{"maintenance", counts},
		}
		if err := RunRole(context.Background(), test.role, components); err != nil {
			t.Fatalf("RunRole(%s): %v", test.role, err)
		}
		if !sameCounts(counts.values, test.want) {
			t.Fatalf("RunRole(%s) counts = %v, want %v", test.role, counts.values, test.want)
		}
	}
}

type roleCounts struct {
	mu     sync.Mutex
	values map[string]int
}

type roleSupervisor struct {
	name   string
	counts *roleCounts
}

func (s roleSupervisor) Run(context.Context) error {
	s.counts.mu.Lock()
	defer s.counts.mu.Unlock()
	s.counts.values[s.name]++
	return nil
}

func sameCounts(got, want map[string]int) bool {
	if len(got) != len(want) {
		return false
	}
	for key, value := range want {
		if got[key] != value {
			return false
		}
	}
	return true
}
