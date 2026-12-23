package profiles

import "github.com/DaleCoopTP/orchestration-core/internal/domain"

// Builtin returns every profile the API serves. The simulator mode is part of
// the immutable profile, so each worker adapter mode needs its own entry.
func Builtin() []domain.RunProfile {
	return []domain.RunProfile{SyntheticEchoProfile(), SyntheticEchoHTTPProfile(), SyntheticEchoReplayProfile()}
}

func SyntheticEchoProfile() domain.RunProfile {
	return syntheticEcho("synthetic-echo", "deterministic")
}

// SyntheticEchoHTTPProfile runs on workers with SIMULATOR_ADAPTER_MODE=http.
func SyntheticEchoHTTPProfile() domain.RunProfile {
	return syntheticEcho("synthetic-echo-http", "http")
}

// SyntheticEchoReplayProfile runs on workers with SIMULATOR_ADAPTER_MODE=replay.
func SyntheticEchoReplayProfile() domain.RunProfile {
	return syntheticEcho("synthetic-echo-replay", "replay")
}

func syntheticEcho(key domain.ProfileKey, simulatorMode string) domain.RunProfile {
	stop, err := domain.NewStopPolicy(4, []domain.StopReason{"synthetic_complete"})
	if err != nil {
		panic(err)
	}
	profile, err := domain.NewRunProfile(
		domain.ProfileIdentity{Key: key, Version: "1"},
		domain.ScenarioSpec{Specification: "synthetic_echo_scenario_v1"},
		domain.SimulatorSpec{Mode: simulatorMode, Configuration: "synthetic_echo_simulator_v1"},
		domain.JudgeSpec{
			Criterion: "synthetic_consistency_v1", ResponseProtocol: "synthetic_boolean_response_v1", ScoringProtocol: "binary_basis_points_v1",
		},
		stop,
		domain.ProtocolVersions{
			ProfileSchema: "1", DialogueRequest: "1", DialogueReply: "1", Transcript: "1",
			JudgeRequest: "1", JudgeReply: "1", SeedDerivation: domain.SeedDerivationV1, ResultSummary: "1",
		},
	)
	if err != nil {
		panic(err)
	}
	return profile
}
