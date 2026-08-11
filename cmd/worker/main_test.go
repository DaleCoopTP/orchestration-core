package main

import (
	"errors"
	"testing"

	"github.com/DaleCoopTP/orchestration-core/internal/worker"
)

func TestParseRoleRequiresKnownExplicitFlag(t *testing.T) {
	for _, args := range [][]string{nil, {"--role="}, {"--role=unknown"}, {"dialogue"}} {
		if _, err := parseRole(args); !errors.Is(err, worker.ErrInvalidRole) {
			t.Fatalf("parseRole(%v) error = %v", args, err)
		}
	}
	for _, role := range []string{"dialogue", "judge", "maintenance", "all"} {
		if got, err := parseRole([]string{"--role=" + role}); err != nil || got != role {
			t.Fatalf("parseRole(%s) = %q, %v", role, got, err)
		}
	}
}
