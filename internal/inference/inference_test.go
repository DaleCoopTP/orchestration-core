package inference_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/deterministic"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/replay"
)

func clientRequest() inference.ClientRequest {
	return inference.ClientRequest{Protocol: inference.ProtocolV1, Identity: inference.Identity{RunID: "run", ItemID: "item", DialogueID: "dialogue", Turn: 1}, SimulatorMessage: "hello"}
}

func simulatorRequest() inference.SimulatorRequest {
	return inference.SimulatorRequest{Protocol: inference.ProtocolV1, Identity: inference.Identity{RunID: "run", ItemID: "item", DialogueID: "dialogue", Turn: 1}, Scenario: "synthetic", SimulatorConfig: "mode=v1", ItemSeed: inference.NewItemSeed(make([]byte, 32)), PriorPairs: []inference.TurnPair{{SimulatorMessage: "previous sim", ClientMessage: "previous client"}}, ClientMessage: "hello"}
}
func TestDeterministicPreservesIdentity(t *testing.T) {
	q := clientRequest()
	a := deterministic.Adapters{}
	one, err := a.Reply(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	two, _ := a.Reply(context.Background(), q)
	if one != two || one.Protocol != q.Protocol || one.Identity != q.Identity {
		t.Fatal("non-deterministic or lost identity")
	}
	q.Protocol = "other"
	if _, err := a.Reply(context.Background(), q); !errors.Is(err, inference.ErrUnsupportedProtocol) {
		t.Fatalf("%v", err)
	}
}
func TestJudgeCopiesTranscript(t *testing.T) {
	q := inference.JudgeRequest{Protocol: inference.ProtocolV1, Identity: inference.Identity{RunID: "run", ItemID: "item", DialogueID: "dialogue"}, Criterion: "trusted", ResponseProtocol: "response/v1", ScoringProtocol: "scoring/v1", Transcript: []string{"untrusted"}}
	copied := q.Clone()
	q.Transcript[0] = "changed"
	if copied.Transcript[0] != "untrusted" {
		t.Fatal("slice was not copied")
	}
	if err := q.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestSimulatorContextValidationAndDeterminism(t *testing.T) {
	q := simulatorRequest()
	adapter := deterministic.Adapters{}
	first, err := adapter.Simulate(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	second, _ := adapter.Simulate(context.Background(), q)
	if first != second {
		t.Fatal("same request differs")
	}
	q.ItemSeed.Value[0] = 1
	changedSeed, _ := adapter.Simulate(context.Background(), q)
	if changedSeed == first {
		t.Fatal("seed did not affect response")
	}
	q = simulatorRequest()
	q.PriorPairs[0].ClientMessage = "different"
	changedHistory, _ := adapter.Simulate(context.Background(), q)
	if changedHistory == first {
		t.Fatal("history did not affect response")
	}
	q = simulatorRequest()
	q.Scenario = ""
	if err := q.Validate(); !errors.Is(err, inference.ErrInvalidRequest) {
		t.Fatalf("%v", err)
	}
}

func TestPairsAreCompleteBoundedAndCopied(t *testing.T) {
	q := simulatorRequest()
	copied := q.Clone()
	q.PriorPairs[0].ClientMessage = "changed"
	q.ItemSeed.Value[0] = 1
	if copied.PriorPairs[0].ClientMessage != "previous client" || copied.ItemSeed.Value[0] != 0 {
		t.Fatal("history was not copied")
	}
	q = simulatorRequest()
	q.PriorPairs = append(q.PriorPairs, inference.TurnPair{SimulatorMessage: "only simulator"})
	if err := q.Validate(); !errors.Is(err, inference.ErrInvalidRequest) {
		t.Fatalf("%v", err)
	}
}

func TestReplayDoesNotRetainMutableRequestHistory(t *testing.T) {
	q := clientRequest()
	q.PriorPairs = []inference.TurnPair{{SimulatorMessage: "sim", ClientMessage: "client"}}
	payload := `{"schema":"inference-replay/v1","client":[{"request":{"protocol":"inference/v1","identity":{"run_id":"run","item_id":"item","dialogue_id":"dialogue","turn":1},"simulator_message":"hello","prior_pairs":[{"simulator_message":"sim","client_message":"client"}]},"response":{"protocol":"inference/v1","identity":{"run_id":"run","item_id":"item","dialogue_id":"dialogue","turn":1},"message":"answer"}}]}`
	a, err := replay.Load(strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Reply(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	q.PriorPairs[0].ClientMessage = "changed"
	q.PriorPairs[0].ClientMessage = "client"
	response, err := a.Reply(context.Background(), q)
	if err != nil || response.Message != "answer" {
		t.Fatalf("%v %v", response, err)
	}
}

func TestJudgeRequiresDialogueIdentity(t *testing.T) {
	q := inference.JudgeRequest{Protocol: inference.ProtocolV1, Identity: inference.Identity{RunID: "run", ItemID: "item"}, Criterion: "trusted", ResponseProtocol: "response/v1", ScoringProtocol: "scoring/v1"}
	if err := q.Validate(); !errors.Is(err, inference.ErrInvalidRequest) {
		t.Fatalf("%v", err)
	}
}

func TestJudgeRequiresTrustedProtocols(t *testing.T) {
	q := inference.JudgeRequest{Protocol: inference.ProtocolV1, Identity: inference.Identity{RunID: "run", ItemID: "item", DialogueID: "dialogue"}, Criterion: "trusted", Transcript: []string{"untrusted"}}
	if err := q.Validate(); !errors.Is(err, inference.ErrInvalidRequest) {
		t.Fatalf("%v", err)
	}
}

func TestJudgeRequiresTrustedCriterion(t *testing.T) {
	q := inference.JudgeRequest{Protocol: inference.ProtocolV1, Identity: inference.Identity{RunID: "run", ItemID: "item", DialogueID: "dialogue"}, ResponseProtocol: "response/v1", ScoringProtocol: "scoring/v1"}
	if err := q.Validate(); !errors.Is(err, inference.ErrInvalidRequest) {
		t.Fatalf("%v", err)
	}
}
func TestReplayExactAndMissing(t *testing.T) {
	q := clientRequest()
	payload := `{"schema":"inference-replay/v1","client":[{"request":{"protocol":"inference/v1","identity":{"run_id":"run","item_id":"item","dialogue_id":"dialogue","turn":1},"simulator_message":"hello","prior_pairs":null},"response":{"protocol":"inference/v1","identity":{"run_id":"run","item_id":"item","dialogue_id":"dialogue","turn":1},"message":"answer"}}]}`
	a, err := replay.Load(strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	r, err := a.Reply(context.Background(), q)
	if err != nil || r.Message != "answer" {
		t.Fatalf("%v %v", r, err)
	}
	q.Identity.Turn = 2
	if _, err := a.Reply(context.Background(), q); !errors.Is(err, inference.ErrReplayMiss) {
		t.Fatalf("%v", err)
	}
}
func TestReplayDuplicateRejected(t *testing.T) {
	entry := `{"request":{"protocol":"inference/v1","identity":{"run_id":"run","item_id":"item","dialogue_id":"dialogue","turn":1},"simulator_message":"hello","prior_pairs":null},"response":{"protocol":"inference/v1","identity":{"run_id":"run","item_id":"item","dialogue_id":"dialogue","turn":1},"message":"answer"}}`
	_, err := replay.Load(strings.NewReader(`{"schema":"inference-replay/v1","client":[` + entry + `,` + entry + `]}`))
	if !errors.Is(err, inference.ErrConfiguration) {
		t.Fatalf("%v", err)
	}
}
