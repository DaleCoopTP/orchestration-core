package main

import (
	"context"
	"errors"
	"net/http"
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

func TestServeReturnsOperationalErrorWhenAdminCannotListen(t *testing.T) {
	stopped := make(chan struct{})
	err := serve(context.Background(), &http.Server{Addr: "invalid-address"}, func(ctx context.Context) error {
		<-ctx.Done()
		close(stopped)
		return nil
	})
	if err == nil {
		t.Fatal("admin listen failure was accepted")
	}
	<-stopped
}

func TestE2EPoliciesRemainValidAndBounded(t *testing.T) {
	if err := e2eRecoveryPolicy().Validate(); err != nil {
		t.Fatalf("recovery policy: %v", err)
	}
	if err := e2eFinalizationPolicy().Validate(); err != nil {
		t.Fatalf("finalization policy: %v", err)
	}
}
