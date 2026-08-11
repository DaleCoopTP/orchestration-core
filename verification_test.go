package orchestration

import (
	"os"
	"strings"
	"testing"
)

func TestVerificationConfiguration(t *testing.T) {
	t.Parallel()

	contents, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}

	for _, expected := range []string{
		"module " + modulePath,
		"go 1.26",
		"tool honnef.co/go/tools/cmd/staticcheck",
		"require honnef.co/go/tools v0.7.0 // indirect",
	} {
		if !strings.Contains(string(contents), expected) {
			t.Errorf("go.mod is missing %q", expected)
		}
	}
}
