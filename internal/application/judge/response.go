package judge

import (
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/DaleCoopTP/orchestration-core/internal/inference"
)

const (
	ResponseVersionV1       = "1"
	ResponseSchemaV1        = "judge-evaluation/v1"
	ResponseProtocolV1      = "synthetic_boolean_response_v1"
	BinaryScoringProtocolV1 = "binary_basis_points_v1"
	MaxResponseBytes        = 64 << 10
)

var ErrInvalidResponse = errors.New("invalid judge response")

type ValidatedResponse struct {
	Schema   string             `json:"schema"`
	Protocol string             `json:"protocol"`
	Identity inference.Identity `json:"identity"`
	Verdict  inference.Verdict  `json:"verdict"`
}

func validateResponse(request inference.JudgeRequest, response inference.JudgeResponse) (ValidatedResponse, string, int, []byte, [32]byte, error) {
	if response.Protocol != inference.ProtocolV1 || response.Identity != request.Identity {
		return ValidatedResponse{}, "", 0, nil, [32]byte{}, ErrInvalidResponse
	}
	var score int
	switch response.Verdict.Code {
	case "pass":
		if response.Verdict.Score != 100 {
			return ValidatedResponse{}, "", 0, nil, [32]byte{}, ErrInvalidResponse
		}
		score = 10000
	case "fail":
		if response.Verdict.Score != 0 {
			return ValidatedResponse{}, "", 0, nil, [32]byte{}, ErrInvalidResponse
		}
	default:
		return ValidatedResponse{}, "", 0, nil, [32]byte{}, ErrInvalidResponse
	}
	validated := ValidatedResponse{
		Schema: ResponseSchemaV1, Protocol: response.Protocol,
		Identity: response.Identity, Verdict: response.Verdict,
	}
	encoded, err := json.Marshal(validated)
	if err != nil || len(encoded) > MaxResponseBytes {
		return ValidatedResponse{}, "", 0, nil, [32]byte{}, ErrInvalidResponse
	}
	return validated, response.Verdict.Code, score, encoded, sha256.Sum256(encoded), nil
}
