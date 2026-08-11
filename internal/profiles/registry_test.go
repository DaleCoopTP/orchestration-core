package profiles

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
)

func TestRegistryResolvesImmutableProfile(t *testing.T) {
	profile := SyntheticEchoProfile()
	registry, err := NewRegistry(profile)
	if err != nil {
		t.Fatalf("NewRegistry() error = %v", err)
	}
	got, err := registry.Resolve(profile.Identity())
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	reasons := got.StopPolicy().AcceptedReasons()
	reasons[0] = "changed"
	again, err := registry.Resolve(profile.Identity())
	if err != nil {
		t.Fatalf("Resolve() replay error = %v", err)
	}
	if again.StopPolicy().AcceptedReasons()[0] == "changed" {
		t.Fatal("resolved profile was mutable through returned data")
	}
}

func TestRegistryRejectsDuplicateIdentity(t *testing.T) {
	profile := SyntheticEchoProfile()
	_, err := NewRegistry(profile, profile)
	if !errors.Is(err, ErrDuplicateProfile) {
		t.Fatalf("NewRegistry() error = %v, want duplicate", err)
	}
}

func TestRegistryReportsMissingProfile(t *testing.T) {
	registry, err := NewRegistry()
	if err != nil {
		t.Fatalf("NewRegistry() error = %v", err)
	}
	_, err = registry.Resolve(domain.ProfileIdentity{Key: "missing", Version: "1"})
	if !errors.Is(err, ErrProfileNotFound) {
		t.Fatalf("Resolve() error = %v, want not found", err)
	}
}

func TestSnapshotIsStableAndComplete(t *testing.T) {
	profile := SyntheticEchoProfile()
	first, err := MarshalSnapshot(profile)
	if err != nil {
		t.Fatalf("MarshalSnapshot() error = %v", err)
	}
	second, err := MarshalSnapshot(profile)
	if err != nil {
		t.Fatalf("MarshalSnapshot() replay error = %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatalf("snapshot is not stable:\n%s\n%s", first, second)
	}
	var snapshot Snapshot
	if err := json.Unmarshal(first, &snapshot); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	want := Snapshot{
		SchemaVersion: SnapshotSchemaVersion,
		Identity:      SnapshotIdentity{Key: "synthetic-echo", Version: "1"},
		Scenario:      SnapshotScenario{Specification: "synthetic_echo_scenario_v1"},
		Simulator:     SnapshotSimulator{Mode: "deterministic", Configuration: "synthetic_echo_simulator_v1"},
		Judge: SnapshotJudge{
			Criterion: "synthetic_consistency_v1", ResponseProtocol: "synthetic_boolean_response_v1", ScoringProtocol: "binary_basis_points_v1",
		},
		StopPolicy: SnapshotStop{
			MaxTurnPairs: 4, AcceptedReasons: []string{"synthetic_complete"}, Precedence: "simulator_stop_wins",
		},
		Protocols: SnapshotProtocols{
			ProfileSchema: "1", DialogueRequest: "1", DialogueReply: "1", Transcript: "1",
			JudgeRequest: "1", JudgeReply: "1", SeedDerivation: "1", ResultSummary: "1",
		},
	}
	if !reflect.DeepEqual(snapshot, want) {
		t.Fatalf("snapshot = %+v, want %+v", snapshot, want)
	}
}

func TestSnapshotStrictRoundTripAndDefensiveCopy(t *testing.T) {
	encoded, err := MarshalSnapshot(SyntheticEchoProfile())
	if err != nil {
		t.Fatal(err)
	}
	profile, err := UnmarshalSnapshot(encoded)
	if err != nil {
		t.Fatalf("UnmarshalSnapshot() error = %v", err)
	}
	reencoded, err := MarshalSnapshot(profile)
	if err != nil || !bytes.Equal(encoded, reencoded) {
		t.Fatalf("round trip = %s / %v", reencoded, err)
	}
	reasons := profile.StopPolicy().AcceptedReasons()
	reasons[0] = "changed"
	if profile.StopPolicy().AcceptedReasons()[0] == "changed" {
		t.Fatal("decoded profile exposed mutable stop reasons")
	}
	for _, invalid := range [][]byte{
		append(append([]byte(nil), encoded...), []byte(" {}")...),
		[]byte(`{"schema_version":"1","unknown":true}`),
		bytes.Replace(encoded, []byte(`"schema_version":"1"`), []byte(`"schema_version":"2"`), 1),
		bytes.Replace(encoded, []byte(`"max_turn_pairs":4`), []byte(`"max_turn_pairs":33`), 1),
	} {
		if _, err := UnmarshalSnapshot(invalid); !errors.Is(err, ErrInvalidSnapshot) {
			t.Fatalf("UnmarshalSnapshot(%s) error = %v", invalid, err)
		}
	}
}
