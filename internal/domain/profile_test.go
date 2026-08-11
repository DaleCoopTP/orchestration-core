package domain

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func testProfileParts(t *testing.T) (ProfileIdentity, ScenarioSpec, SimulatorSpec, JudgeSpec, StopPolicy, ProtocolVersions) {
	t.Helper()
	stop, err := NewStopPolicy(3, []StopReason{"simulator_complete", "simulator_refusal"})
	if err != nil {
		t.Fatalf("NewStopPolicy: %v", err)
	}
	return ProfileIdentity{Key: "synthetic-dialogue", Version: "2026.1"},
		ScenarioSpec{Specification: "synthetic scenario specification"},
		SimulatorSpec{Mode: "deterministic", Configuration: "synthetic configuration"},
		JudgeSpec{Criterion: "synthetic criterion", ResponseProtocol: "synthetic response protocol", ScoringProtocol: "synthetic scoring protocol"},
		stop,
		ProtocolVersions{
			ProfileSchema: "1", DialogueRequest: "1", DialogueReply: "1", Transcript: "1",
			JudgeRequest: "1", JudgeReply: "1", SeedDerivation: SeedDerivationV1, ResultSummary: "1",
		}
}

func TestRunProfileValidationAndImmutability(t *testing.T) {
	t.Parallel()
	identity, scenario, simulator, judge, stop, protocols := testProfileParts(t)
	profile, err := NewRunProfile(identity, scenario, simulator, judge, stop, protocols)
	if err != nil {
		t.Fatalf("NewRunProfile: %v", err)
	}
	if err := profile.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if got := profile.Scenario(); got != scenario {
		t.Fatalf("scenario = %#v, want %#v", got, scenario)
	}
	if got := profile.Simulator(); got != simulator {
		t.Fatalf("simulator = %#v, want %#v", got, simulator)
	}
	if got := profile.Judge(); got != judge {
		t.Fatalf("judge = %#v, want %#v", got, judge)
	}

	provided := []StopReason{"simulator_complete"}
	policy, err := NewStopPolicy(2, provided)
	if err != nil {
		t.Fatalf("NewStopPolicy: %v", err)
	}
	provided[0] = "mutated_after_construction"
	if got := policy.AcceptedReasons(); !reflect.DeepEqual(got, []StopReason{"simulator_complete"}) {
		t.Fatalf("constructor leaked input slice: %q", got)
	}
	returned := policy.AcceptedReasons()
	returned[0] = "mutated_after_return"
	if got := policy.AcceptedReasons(); !reflect.DeepEqual(got, []StopReason{"simulator_complete"}) {
		t.Fatalf("accessor leaked internal slice: %q", got)
	}

	profilePolicy := profile.StopPolicy()
	profileReasons := profilePolicy.AcceptedReasons()
	profileReasons[0] = "mutated_profile_copy"
	if got := profile.StopPolicy().AcceptedReasons(); !reflect.DeepEqual(got, []StopReason{"simulator_complete", "simulator_refusal"}) {
		t.Fatalf("profile leaked stop policy slice: %q", got)
	}
}

func TestRunProfileRejectsInvalidIdentifiers(t *testing.T) {
	t.Parallel()
	invalidTexts := []struct {
		name  string
		value string
	}{
		{"empty", ""},
		{"line feed", "invalid\nvalue"},
		{"tab", "invalid\tvalue"},
		{"c1 control", "invalid\u0085value"},
		{"invalid utf8", string([]byte{0xff})},
		{"oversize", strings.Repeat("x", maxIdentifierBytes+1)},
	}
	fields := []struct {
		name   string
		mutate func(*ProfileIdentity, *ScenarioSpec, *SimulatorSpec, *JudgeSpec, *ProtocolVersions, string)
	}{
		{"identity key", func(identity *ProfileIdentity, _ *ScenarioSpec, _ *SimulatorSpec, _ *JudgeSpec, _ *ProtocolVersions, value string) {
			identity.Key = ProfileKey(value)
		}},
		{"identity version", func(identity *ProfileIdentity, _ *ScenarioSpec, _ *SimulatorSpec, _ *JudgeSpec, _ *ProtocolVersions, value string) {
			identity.Version = ProfileVersion(value)
		}},
		{"simulator mode", func(_ *ProfileIdentity, _ *ScenarioSpec, simulator *SimulatorSpec, _ *JudgeSpec, _ *ProtocolVersions, value string) {
			simulator.Mode = value
		}},
		{"profile schema protocol", func(_ *ProfileIdentity, _ *ScenarioSpec, _ *SimulatorSpec, _ *JudgeSpec, protocols *ProtocolVersions, value string) {
			protocols.ProfileSchema = ProtocolVersion(value)
		}},
		{"dialogue request protocol", func(_ *ProfileIdentity, _ *ScenarioSpec, _ *SimulatorSpec, _ *JudgeSpec, protocols *ProtocolVersions, value string) {
			protocols.DialogueRequest = ProtocolVersion(value)
		}},
		{"dialogue reply protocol", func(_ *ProfileIdentity, _ *ScenarioSpec, _ *SimulatorSpec, _ *JudgeSpec, protocols *ProtocolVersions, value string) {
			protocols.DialogueReply = ProtocolVersion(value)
		}},
		{"transcript protocol", func(_ *ProfileIdentity, _ *ScenarioSpec, _ *SimulatorSpec, _ *JudgeSpec, protocols *ProtocolVersions, value string) {
			protocols.Transcript = ProtocolVersion(value)
		}},
		{"judge request protocol", func(_ *ProfileIdentity, _ *ScenarioSpec, _ *SimulatorSpec, _ *JudgeSpec, protocols *ProtocolVersions, value string) {
			protocols.JudgeRequest = ProtocolVersion(value)
		}},
		{"judge reply protocol", func(_ *ProfileIdentity, _ *ScenarioSpec, _ *SimulatorSpec, _ *JudgeSpec, protocols *ProtocolVersions, value string) {
			protocols.JudgeReply = ProtocolVersion(value)
		}},
		{"seed derivation protocol", func(_ *ProfileIdentity, _ *ScenarioSpec, _ *SimulatorSpec, _ *JudgeSpec, protocols *ProtocolVersions, value string) {
			protocols.SeedDerivation = ProtocolVersion(value)
		}},
		{"result summary protocol", func(_ *ProfileIdentity, _ *ScenarioSpec, _ *SimulatorSpec, _ *JudgeSpec, protocols *ProtocolVersions, value string) {
			protocols.ResultSummary = ProtocolVersion(value)
		}},
	}
	for _, field := range fields {
		for _, invalid := range invalidTexts {
			t.Run(field.name+"/"+invalid.name, func(t *testing.T) {
				identity, scenario, simulator, judge, stop, protocols := testProfileParts(t)
				field.mutate(&identity, &scenario, &simulator, &judge, &protocols, invalid.value)
				_, err := NewRunProfile(identity, scenario, simulator, judge, stop, protocols)
				if !errors.Is(err, ErrInvalidValue) {
					t.Fatalf("NewRunProfile error = %v, want invalid value", err)
				}
			})
		}
	}
}

func TestRunProfileAcceptsExactIdentifierLimit(t *testing.T) {
	t.Parallel()
	value := strings.Repeat("x", maxIdentifierBytes)
	tests := []struct {
		name   string
		mutate func(*ProfileIdentity, *SimulatorSpec, *ProtocolVersions)
	}{
		{"profile key", func(identity *ProfileIdentity, _ *SimulatorSpec, _ *ProtocolVersions) {
			identity.Key = ProfileKey(value)
		}},
		{"profile version", func(identity *ProfileIdentity, _ *SimulatorSpec, _ *ProtocolVersions) {
			identity.Version = ProfileVersion(value)
		}},
		{"simulator mode", func(_ *ProfileIdentity, simulator *SimulatorSpec, _ *ProtocolVersions) { simulator.Mode = value }},
		{"profile schema", func(_ *ProfileIdentity, _ *SimulatorSpec, protocols *ProtocolVersions) {
			protocols.ProfileSchema = ProtocolVersion(value)
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			identity, scenario, simulator, judge, stop, protocols := testProfileParts(t)
			test.mutate(&identity, &simulator, &protocols)
			if _, err := NewRunProfile(identity, scenario, simulator, judge, stop, protocols); err != nil {
				t.Fatalf("NewRunProfile: %v", err)
			}
		})
	}
}

func TestRunProfileRejectsInvalidSnapshotContent(t *testing.T) {
	t.Parallel()
	invalidTexts := []struct {
		name  string
		value string
	}{
		{"empty", ""},
		{"nul", "invalid\x00value"},
		{"c0 control", "invalid\x1fvalue"},
		{"c1 control", "invalid\u0085value"},
		{"invalid utf8", string([]byte{0xff})},
		{"oversize", strings.Repeat("x", maxSnapshotContentBytes+1)},
	}
	fields := []struct {
		name   string
		mutate func(*ScenarioSpec, *SimulatorSpec, *JudgeSpec, string)
	}{
		{"scenario specification", func(scenario *ScenarioSpec, _ *SimulatorSpec, _ *JudgeSpec, value string) {
			scenario.Specification = value
		}},
		{"simulator configuration", func(_ *ScenarioSpec, simulator *SimulatorSpec, _ *JudgeSpec, value string) {
			simulator.Configuration = value
		}},
		{"judge criterion", func(_ *ScenarioSpec, _ *SimulatorSpec, judge *JudgeSpec, value string) { judge.Criterion = value }},
		{"judge response protocol", func(_ *ScenarioSpec, _ *SimulatorSpec, judge *JudgeSpec, value string) {
			judge.ResponseProtocol = value
		}},
		{"judge scoring protocol", func(_ *ScenarioSpec, _ *SimulatorSpec, judge *JudgeSpec, value string) { judge.ScoringProtocol = value }},
	}
	for _, field := range fields {
		for _, invalid := range invalidTexts {
			t.Run(field.name+"/"+invalid.name, func(t *testing.T) {
				identity, scenario, simulator, judge, stop, protocols := testProfileParts(t)
				field.mutate(&scenario, &simulator, &judge, invalid.value)
				_, err := NewRunProfile(identity, scenario, simulator, judge, stop, protocols)
				if !errors.Is(err, ErrInvalidValue) {
					t.Fatalf("NewRunProfile error = %v, want invalid value", err)
				}
			})
		}
	}
}

func TestRunProfileAcceptsMultilineSnapshotContentBeyondIdentifierLimit(t *testing.T) {
	t.Parallel()
	identity, scenario, simulator, judge, stop, protocols := testProfileParts(t)
	multiline := strings.Repeat("x", maxIdentifierBytes+1) + "\nline\tvalue\r\n"
	scenario.Specification = multiline
	simulator.Configuration = multiline
	judge.Criterion = multiline
	judge.ResponseProtocol = multiline
	judge.ScoringProtocol = multiline
	if _, err := NewRunProfile(identity, scenario, simulator, judge, stop, protocols); err != nil {
		t.Fatalf("NewRunProfile: %v", err)
	}
}

func TestRunProfileAcceptsExactSnapshotContentLimit(t *testing.T) {
	t.Parallel()
	value := strings.Repeat("x", maxSnapshotContentBytes)
	tests := []struct {
		name   string
		mutate func(*ScenarioSpec, *SimulatorSpec, *JudgeSpec)
	}{
		{"scenario specification", func(scenario *ScenarioSpec, _ *SimulatorSpec, _ *JudgeSpec) { scenario.Specification = value }},
		{"simulator configuration", func(_ *ScenarioSpec, simulator *SimulatorSpec, _ *JudgeSpec) { simulator.Configuration = value }},
		{"judge criterion", func(_ *ScenarioSpec, _ *SimulatorSpec, judge *JudgeSpec) { judge.Criterion = value }},
		{"judge response protocol", func(_ *ScenarioSpec, _ *SimulatorSpec, judge *JudgeSpec) { judge.ResponseProtocol = value }},
		{"judge scoring protocol", func(_ *ScenarioSpec, _ *SimulatorSpec, judge *JudgeSpec) { judge.ScoringProtocol = value }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			identity, scenario, simulator, judge, stop, protocols := testProfileParts(t)
			test.mutate(&scenario, &simulator, &judge)
			if _, err := NewRunProfile(identity, scenario, simulator, judge, stop, protocols); err != nil {
				t.Fatalf("NewRunProfile: %v", err)
			}
		})
	}
}

func TestRunProfileRejectsUnsupportedSeedVersion(t *testing.T) {
	t.Parallel()
	identity, scenario, simulator, judge, stop, protocols := testProfileParts(t)
	protocols.SeedDerivation = "2"
	if _, err := NewRunProfile(identity, scenario, simulator, judge, stop, protocols); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("unsupported seed version error = %v, want invalid value", err)
	}
}

func TestStopPolicyValidation(t *testing.T) {
	t.Parallel()
	tooLong := StopReason(strings.Repeat("x", maxIdentifierBytes+1))
	tests := []struct {
		name      string
		max       uint64
		reasons   []StopReason
		wantError bool
	}{
		{name: "valid", max: 2, reasons: []StopReason{"simulator_complete"}},
		{name: "zero cap", max: 0, reasons: []StopReason{"simulator_complete"}, wantError: true},
		{name: "empty reasons", max: 2},
		{name: "turn cap reason", max: 2, reasons: []StopReason{StopReasonTurnCap}, wantError: true},
		{name: "control reason", max: 2, reasons: []StopReason{"bad\nreason"}, wantError: true},
		{name: "invalid utf8 reason", max: 2, reasons: []StopReason{StopReason(string([]byte{0xff}))}, wantError: true},
		{name: "oversize reason", max: 2, reasons: []StopReason{tooLong}, wantError: true},
		{name: "duplicate reason", max: 2, reasons: []StopReason{"same", "same"}, wantError: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			policy, err := NewStopPolicy(test.max, test.reasons)
			if test.wantError {
				if !errors.Is(err, ErrInvalidValue) {
					t.Fatalf("NewStopPolicy error = %v, want invalid value", err)
				}
				return
			}
			if err != nil || policy.Precedence() != StopPrecedenceSimulatorWins {
				t.Fatalf("NewStopPolicy = (%#v, %v)", policy, err)
			}
		})
	}
	if err := (StopPolicy{maxTurnPairs: 1, accepted: []StopReason{"ok"}, precedence: "cap_wins"}).Validate(); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("invalid precedence error = %v, want invalid value", err)
	}
}

func TestStopPolicyCapOnly(t *testing.T) {
	t.Parallel()
	policy, err := NewStopPolicy(2, nil)
	if err != nil {
		t.Fatalf("NewStopPolicy: %v", err)
	}
	if reasons := policy.AcceptedReasons(); len(reasons) != 0 {
		t.Fatalf("AcceptedReasons = %q, want empty", reasons)
	}
	belowCap, err := policy.Resolve(1, "")
	if err != nil || belowCap.Stop {
		t.Fatalf("below-cap Resolve = (%+v, %v)", belowCap, err)
	}
	atCap, err := policy.Resolve(2, "")
	if err != nil || atCap != (StopDecision{Stop: true, Reason: StopReasonTurnCap}) {
		t.Fatalf("at-cap Resolve = (%+v, %v)", atCap, err)
	}
	if _, err := policy.Resolve(1, "simulator_complete"); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("unaccepted simulator Resolve error = %v, want invalid value", err)
	}
}

func TestStopPolicyResolution(t *testing.T) {
	t.Parallel()
	policy, err := NewStopPolicy(3, []StopReason{"simulator_complete"})
	if err != nil {
		t.Fatalf("NewStopPolicy: %v", err)
	}

	tests := []struct {
		name      string
		pairs     uint64
		reason    StopReason
		want      StopDecision
		wantError bool
	}{
		{name: "below cap", pairs: 2},
		{name: "at cap", pairs: 3, want: StopDecision{Stop: true, Reason: StopReasonTurnCap}},
		{name: "simulator stop", pairs: 2, reason: "simulator_complete", want: StopDecision{Stop: true, Reason: "simulator_complete"}},
		{name: "simulator wins at cap", pairs: 3, reason: "simulator_complete", want: StopDecision{Stop: true, Reason: "simulator_complete"}},
		{name: "unaccepted simulator reason", pairs: 2, reason: "unexpected", wantError: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := policy.Resolve(test.pairs, test.reason)
			if test.wantError {
				if !errors.Is(err, ErrInvalidValue) {
					t.Fatalf("Resolve error = %v, want invalid value", err)
				}
				return
			}
			if err != nil || got != test.want {
				t.Fatalf("Resolve = (%+v, %v), want (%+v, nil)", got, err, test.want)
			}
		})
	}
}
