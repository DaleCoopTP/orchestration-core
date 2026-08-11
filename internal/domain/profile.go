package domain

import (
	"unicode"
	"unicode/utf8"
)

const (
	maxIdentifierBytes      = 256
	maxSnapshotContentBytes = 16 * 1024
)

type ProfileKey string

type ProfileVersion string

type ProtocolVersion string

type ProfileIdentity struct {
	Key     ProfileKey
	Version ProfileVersion
}

func (i ProfileIdentity) Validate() error {
	if !validIdentifier(string(i.Key)) {
		return invalidValue("profile key")
	}
	if !validIdentifier(string(i.Version)) {
		return invalidValue("profile version")
	}
	return nil
}

type ScenarioSpec struct {
	Specification string
}

type SimulatorSpec struct {
	Mode          string
	Configuration string
}

type JudgeSpec struct {
	Criterion        string
	ResponseProtocol string
	ScoringProtocol  string
}

type ProtocolVersions struct {
	ProfileSchema   ProtocolVersion
	DialogueRequest ProtocolVersion
	DialogueReply   ProtocolVersion
	Transcript      ProtocolVersion
	JudgeRequest    ProtocolVersion
	JudgeReply      ProtocolVersion
	SeedDerivation  ProtocolVersion
	ResultSummary   ProtocolVersion
}

const SeedDerivationV1 ProtocolVersion = "1"

const MaxDialogueTurnPairsV1 uint64 = 32

func (v ProtocolVersions) Validate() error {
	for _, value := range []ProtocolVersion{
		v.ProfileSchema, v.DialogueRequest, v.DialogueReply, v.Transcript,
		v.JudgeRequest, v.JudgeReply, v.SeedDerivation, v.ResultSummary,
	} {
		if !validIdentifier(string(value)) {
			return invalidValue("protocol version")
		}
	}
	if v.SeedDerivation != SeedDerivationV1 {
		return invalidValue("seed derivation protocol")
	}
	return nil
}

type StopReason string

const StopReasonTurnCap StopReason = "turn_cap"

type StopPrecedence string

const StopPrecedenceSimulatorWins StopPrecedence = "simulator_stop_wins"

type StopDecision struct {
	Stop   bool
	Reason StopReason
}

type StopPolicy struct {
	maxTurnPairs uint64
	accepted     []StopReason
	precedence   StopPrecedence
}

func NewStopPolicy(maxTurnPairs uint64, accepted []StopReason) (StopPolicy, error) {
	if maxTurnPairs == 0 || maxTurnPairs > MaxDialogueTurnPairsV1 {
		return StopPolicy{}, invalidValue("max turn pairs")
	}
	seen := make(map[StopReason]struct{}, len(accepted))
	copyAccepted := make([]StopReason, len(accepted))
	for i, reason := range accepted {
		if reason == StopReasonTurnCap || !validIdentifier(string(reason)) {
			return StopPolicy{}, invalidValue("accepted stop reason")
		}
		if _, exists := seen[reason]; exists {
			return StopPolicy{}, invalidValue("accepted stop reasons")
		}
		seen[reason] = struct{}{}
		copyAccepted[i] = reason
	}

	return StopPolicy{
		maxTurnPairs: maxTurnPairs,
		accepted:     copyAccepted,
		precedence:   StopPrecedenceSimulatorWins,
	}, nil
}

func (p StopPolicy) MaxTurnPairs() uint64 { return p.maxTurnPairs }

func (p StopPolicy) Precedence() StopPrecedence { return p.precedence }

func (p StopPolicy) AcceptedReasons() []StopReason {
	return append([]StopReason(nil), p.accepted...)
}

func (p StopPolicy) Validate() error {
	if p.precedence != StopPrecedenceSimulatorWins {
		return invalidValue("stop precedence")
	}
	_, err := NewStopPolicy(p.maxTurnPairs, p.accepted)
	return err
}

func (p StopPolicy) Resolve(completedPairs uint64, simulatorReason StopReason) (StopDecision, error) {
	if err := p.Validate(); err != nil {
		return StopDecision{}, err
	}
	if simulatorReason != "" {
		if !p.accepts(simulatorReason) {
			return StopDecision{}, invalidValue("simulator stop reason")
		}
		return StopDecision{Stop: true, Reason: simulatorReason}, nil
	}
	if completedPairs >= p.maxTurnPairs {
		return StopDecision{Stop: true, Reason: StopReasonTurnCap}, nil
	}
	return StopDecision{}, nil
}

func (p StopPolicy) accepts(reason StopReason) bool {
	for _, accepted := range p.accepted {
		if accepted == reason {
			return true
		}
	}
	return false
}

type RunProfile struct {
	identity  ProfileIdentity
	scenario  ScenarioSpec
	simulator SimulatorSpec
	judge     JudgeSpec
	stop      StopPolicy
	protocols ProtocolVersions
}

func NewRunProfile(
	identity ProfileIdentity,
	scenario ScenarioSpec,
	simulator SimulatorSpec,
	judge JudgeSpec,
	stop StopPolicy,
	protocols ProtocolVersions,
) (RunProfile, error) {
	if err := validateProfileParts(identity, scenario, simulator, judge, stop, protocols); err != nil {
		return RunProfile{}, err
	}
	copyStop, err := NewStopPolicy(stop.maxTurnPairs, stop.accepted)
	if err != nil {
		return RunProfile{}, err
	}
	return RunProfile{
		identity: identity, scenario: scenario, simulator: simulator, judge: judge,
		stop: copyStop, protocols: protocols,
	}, nil
}

func (p RunProfile) Validate() error {
	return validateProfileParts(p.identity, p.scenario, p.simulator, p.judge, p.stop, p.protocols)
}

func (p RunProfile) Identity() ProfileIdentity { return p.identity }

func (p RunProfile) Scenario() ScenarioSpec { return p.scenario }

func (p RunProfile) Simulator() SimulatorSpec { return p.simulator }

func (p RunProfile) Judge() JudgeSpec { return p.judge }

func (p RunProfile) StopPolicy() StopPolicy {
	copyStop, _ := NewStopPolicy(p.stop.maxTurnPairs, p.stop.accepted)
	return copyStop
}

func (p RunProfile) ProtocolVersions() ProtocolVersions { return p.protocols }

func validateProfileParts(identity ProfileIdentity, scenario ScenarioSpec, simulator SimulatorSpec, judge JudgeSpec, stop StopPolicy, protocols ProtocolVersions) error {
	if err := identity.Validate(); err != nil {
		return err
	}
	if !validSnapshotContent(scenario.Specification) {
		return invalidValue("scenario specification")
	}
	if !validIdentifier(simulator.Mode) || !validSnapshotContent(simulator.Configuration) {
		return invalidValue("simulator configuration")
	}
	if !validSnapshotContent(judge.Criterion) || !validSnapshotContent(judge.ResponseProtocol) || !validSnapshotContent(judge.ScoringProtocol) {
		return invalidValue("judge configuration")
	}
	if err := stop.Validate(); err != nil {
		return err
	}
	return protocols.Validate()
}

func validIdentifier(value string) bool {
	return value != "" && len(value) <= maxIdentifierBytes && utf8.ValidString(value) && !containsUnicodeControl(value)
}

func validSnapshotContent(value string) bool {
	if value == "" || len(value) > maxSnapshotContentBytes || !utf8.ValidString(value) {
		return false
	}
	for _, character := range value {
		if character == '\r' || character == '\n' || character == '\t' {
			continue
		}
		if unicode.IsControl(character) {
			return false
		}
	}
	return true
}

func containsUnicodeControl(value string) bool {
	for _, character := range value {
		if unicode.IsControl(character) {
			return true
		}
	}
	return false
}
