package main

import (
	"testing"

	appdialogue "github.com/DaleCoopTP/orchestration-core/internal/application/dialogue"
	"github.com/DaleCoopTP/orchestration-core/internal/config"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/deterministic"
	"github.com/DaleCoopTP/orchestration-core/internal/profiles"
)

func TestEverySimulatorAdapterModeHasAServedProfile(t *testing.T) {
	for _, mode := range []string{"deterministic", "http", "replay"} {
		if _, err := (adapterLoader{}).load("simulator", config.InferenceAdapter{Mode: mode}); err != nil && err.Error() == "inference adapter mode is unsupported" {
			t.Fatalf("worker does not support mode %s", mode)
		}
		resolver := appdialogue.StaticSimulatorResolver{Mode: mode, Simulator: deterministic.Adapters{}}
		served := false
		for _, profile := range profiles.Builtin() {
			if _, ok := resolver.ResolveSimulator(profile.Simulator().Mode); ok {
				served = true
			}
		}
		if !served {
			t.Fatalf("no built-in profile runs on SIMULATOR_ADAPTER_MODE=%s", mode)
		}
	}
}
