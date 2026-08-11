package deterministic

import (
	"context"
	"encoding/json"

	"github.com/DaleCoopTP/orchestration-core/internal/inference"
)

type Adapters struct{}

func (Adapters) Simulate(_ context.Context, q inference.SimulatorRequest) (inference.SimulatorResponse, error) {
	if err := q.Validate(); err != nil {
		return inference.SimulatorResponse{}, err
	}
	encoded, _ := json.Marshal(q)
	return inference.SimulatorResponse{Protocol: q.Protocol, Identity: q.Identity, Message: "sim:" + inference.SyntheticKey(string(encoded))}, nil
}
func (Adapters) Reply(_ context.Context, q inference.ClientRequest) (inference.ClientResponse, error) {
	if err := q.Validate(); err != nil {
		return inference.ClientResponse{}, err
	}
	encoded, _ := json.Marshal(q)
	return inference.ClientResponse{Protocol: q.Protocol, Identity: q.Identity, Message: "client:" + inference.SyntheticKey(string(encoded))}, nil
}
func (Adapters) Judge(_ context.Context, q inference.JudgeRequest) (inference.JudgeResponse, error) {
	if err := q.Validate(); err != nil {
		return inference.JudgeResponse{}, err
	}
	verdict := inference.Verdict{Code: "fail", Score: 0}
	if len(q.Transcript)%2 == 0 {
		verdict = inference.Verdict{Code: "pass", Score: 100}
	}
	return inference.JudgeResponse{Protocol: q.Protocol, Identity: q.Identity, Verdict: verdict}, nil
}
