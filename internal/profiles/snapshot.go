package profiles

import (
	"encoding/json"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
)

const SnapshotSchemaVersion = "1"

type Snapshot struct {
	SchemaVersion string            `json:"schema_version"`
	Identity      SnapshotIdentity  `json:"identity"`
	Scenario      SnapshotScenario  `json:"scenario"`
	Simulator     SnapshotSimulator `json:"simulator"`
	Judge         SnapshotJudge     `json:"judge"`
	StopPolicy    SnapshotStop      `json:"stop_policy"`
	Protocols     SnapshotProtocols `json:"protocols"`
}

type SnapshotIdentity struct {
	Key     string `json:"key"`
	Version string `json:"version"`
}

type SnapshotScenario struct {
	Specification string `json:"specification"`
}

type SnapshotSimulator struct {
	Mode          string `json:"mode"`
	Configuration string `json:"configuration"`
}

type SnapshotJudge struct {
	Criterion        string `json:"criterion"`
	ResponseProtocol string `json:"response_protocol"`
	ScoringProtocol  string `json:"scoring_protocol"`
}

type SnapshotStop struct {
	MaxTurnPairs    uint64   `json:"max_turn_pairs"`
	AcceptedReasons []string `json:"accepted_reasons"`
	Precedence      string   `json:"precedence"`
}

type SnapshotProtocols struct {
	ProfileSchema   string `json:"profile_schema"`
	DialogueRequest string `json:"dialogue_request"`
	DialogueReply   string `json:"dialogue_reply"`
	Transcript      string `json:"transcript"`
	JudgeRequest    string `json:"judge_request"`
	JudgeReply      string `json:"judge_reply"`
	SeedDerivation  string `json:"seed_derivation"`
	ResultSummary   string `json:"result_summary"`
}

func MarshalSnapshot(profile domain.RunProfile) ([]byte, error) {
	if err := profile.Validate(); err != nil {
		return nil, err
	}
	identity := profile.Identity()
	scenario := profile.Scenario()
	simulator := profile.Simulator()
	judge := profile.Judge()
	stop := profile.StopPolicy()
	protocols := profile.ProtocolVersions()
	reasons := stop.AcceptedReasons()
	accepted := make([]string, len(reasons))
	for i, reason := range reasons {
		accepted[i] = string(reason)
	}
	return json.Marshal(Snapshot{
		SchemaVersion: SnapshotSchemaVersion,
		Identity:      SnapshotIdentity{Key: string(identity.Key), Version: string(identity.Version)},
		Scenario:      SnapshotScenario{Specification: scenario.Specification},
		Simulator:     SnapshotSimulator{Mode: simulator.Mode, Configuration: simulator.Configuration},
		Judge: SnapshotJudge{
			Criterion: judge.Criterion, ResponseProtocol: judge.ResponseProtocol, ScoringProtocol: judge.ScoringProtocol,
		},
		StopPolicy: SnapshotStop{
			MaxTurnPairs: stop.MaxTurnPairs(), AcceptedReasons: accepted, Precedence: string(stop.Precedence()),
		},
		Protocols: SnapshotProtocols{
			ProfileSchema: string(protocols.ProfileSchema), DialogueRequest: string(protocols.DialogueRequest),
			DialogueReply: string(protocols.DialogueReply), Transcript: string(protocols.Transcript),
			JudgeRequest: string(protocols.JudgeRequest), JudgeReply: string(protocols.JudgeReply),
			SeedDerivation: string(protocols.SeedDerivation), ResultSummary: string(protocols.ResultSummary),
		},
	})
}
