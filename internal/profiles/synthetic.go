package profiles

import "github.com/DaleCoopTP/orchestration-core/internal/domain"

func SyntheticEchoProfile() domain.RunProfile {
	stop, err := domain.NewStopPolicy(4, []domain.StopReason{"synthetic_complete"})
	if err != nil {
		panic(err)
	}
	profile, err := domain.NewRunProfile(
		domain.ProfileIdentity{Key: "synthetic-echo", Version: "1"},
		domain.ScenarioSpec{Specification: "synthetic_echo_scenario_v1"},
		domain.SimulatorSpec{Mode: "deterministic", Configuration: "synthetic_echo_simulator_v1"},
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
