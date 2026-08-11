package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
)

func TestRunRejectsInvalidInvocation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		args        []string
		databaseURL string
		want        error
	}{
		{name: "missing command", want: errCommandRequired},
		{name: "too many commands", args: []string{"up", "down"}, want: errUnknownCommand},
		{name: "unknown command", args: []string{"status"}, want: errUnknownCommand},
		{name: "missing URL", args: []string{"up"}, want: pgstore.ErrDatabaseURLRequired},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := run(context.Background(), test.args, test.databaseURL, &bytes.Buffer{})
			if !errors.Is(err, test.want) {
				t.Fatalf("run() error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestRunDoesNotExposeDatabaseURL(t *testing.T) {
	t.Parallel()

	credential := "private-value"
	databaseURL := "postgres://user:" + credential + "@%gh:5432/db"
	err := run(context.Background(), []string{"version"}, databaseURL, &bytes.Buffer{})
	if err == nil {
		t.Fatal("run() error = nil, want invalid configuration")
	}
	if strings.Contains(err.Error(), databaseURL) || strings.Contains(err.Error(), credential) {
		t.Fatalf("run() exposed database URL: %v", err)
	}
}
