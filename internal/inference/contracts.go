// Package inference defines the narrow, synthetic boundary for external inference.
package inference

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

const ProtocolV1 = "inference/v1"

const maxTextBytes = 8 << 10
const maxPriorPairs = 32

const SeedEncodingV1 = "base64-v1"

var (
	ErrInvalidRequest      = errors.New("invalid inference request")
	ErrIdentityMismatch    = errors.New("inference identity mismatch")
	ErrUnsupportedProtocol = errors.New("unsupported inference protocol")
	ErrReplayMiss          = errors.New("inference replay miss")
	ErrInvalidRemote       = errors.New("invalid remote inference response")
	ErrResponseTooLarge    = errors.New("inference response too large")
	ErrRemoteFailure       = errors.New("inference remote failure")
	ErrRemoteRejected      = errors.New("inference remote request rejected")
	ErrTimeout             = errors.New("inference timeout")
	ErrCancelled           = errors.New("inference cancelled")
	ErrConfiguration       = errors.New("inference configuration error")
)

// UnavailableError is a remote failure that is worth retrying no sooner than
// RetryAfter, because every endpoint is throttled or failing.
type UnavailableError struct{ RetryAfter time.Duration }

func (*UnavailableError) Error() string { return "inference endpoints are unavailable" }

func (*UnavailableError) Unwrap() error { return ErrRemoteFailure }

type Identity struct {
	RunID      string `json:"run_id"`
	ItemID     string `json:"item_id"`
	DialogueID string `json:"dialogue_id"`
	Turn       int    `json:"turn"`
}

func (i Identity) ValidateDialogueTurn() error {
	if !validID(i.RunID) || !validID(i.ItemID) || !validID(i.DialogueID) || i.Turn < 1 {
		return fmt.Errorf("%w: dialogue identity", ErrInvalidRequest)
	}
	return nil
}

func (i Identity) ValidateJudge() error {
	if !validID(i.RunID) || !validID(i.ItemID) || !validID(i.DialogueID) || i.Turn != 0 {
		return fmt.Errorf("%w: judge identity", ErrInvalidRequest)
	}
	return nil
}

func validID(v string) bool       { return v != "" && len(v) <= 128 && utf8.ValidString(v) }
func validText(v string) bool     { return utf8.ValidString(v) && len(v) <= maxTextBytes }
func validProtocol(v string) bool { return v == ProtocolV1 }

type SimulatorRequest struct {
	Protocol        string     `json:"protocol"`
	Identity        Identity   `json:"identity"`
	Scenario        string     `json:"scenario"`
	SimulatorConfig string     `json:"simulator_config"`
	ItemSeed        ItemSeed   `json:"item_seed"`
	PriorPairs      []TurnPair `json:"prior_pairs"`
	ClientMessage   string     `json:"client_message"`
}
type SimulatorResponse struct {
	Protocol   string   `json:"protocol"`
	Identity   Identity `json:"identity"`
	Message    string   `json:"message"`
	StopReason string   `json:"stop_reason,omitempty"`
}
type ClientRequest struct {
	Protocol         string     `json:"protocol"`
	Identity         Identity   `json:"identity"`
	SimulatorMessage string     `json:"simulator_message"`
	PriorPairs       []TurnPair `json:"prior_pairs"`
}
type ClientResponse struct {
	Protocol string   `json:"protocol"`
	Identity Identity `json:"identity"`
	Message  string   `json:"message"`
}
type Verdict struct {
	Code  string `json:"code"`
	Score int    `json:"score"`
}
type JudgeRequest struct {
	Protocol         string   `json:"protocol"`
	Identity         Identity `json:"identity"`
	Criterion        string   `json:"criterion"`
	ResponseProtocol string   `json:"response_protocol"`
	ScoringProtocol  string   `json:"scoring_protocol"`
	Transcript       []string `json:"transcript"`
}

type TurnPair struct {
	SimulatorMessage string `json:"simulator_message"`
	ClientMessage    string `json:"client_message"`
}

type ItemSeed struct {
	Encoding string `json:"encoding"`
	Value    []byte `json:"value"`
}

func (s ItemSeed) Validate() error {
	if s.Encoding != SeedEncodingV1 || len(s.Value) != sha256.Size {
		return fmt.Errorf("%w: item seed", ErrInvalidRequest)
	}
	return nil
}

func (s ItemSeed) Clone() ItemSeed { s.Value = append([]byte(nil), s.Value...); return s }

func NewItemSeed(value []byte) ItemSeed {
	return ItemSeed{Encoding: SeedEncodingV1, Value: append([]byte(nil), value...)}
}

type JudgeResponse struct {
	Protocol string   `json:"protocol"`
	Identity Identity `json:"identity"`
	Verdict  Verdict  `json:"verdict"`
}

func (r SimulatorRequest) Validate() error {
	if err := validateDialogue(r.Protocol, r.Identity, r.ClientMessage); err != nil {
		return err
	}
	if !validText(r.Scenario) || !validText(r.SimulatorConfig) || r.Scenario == "" || r.SimulatorConfig == "" {
		return fmt.Errorf("%w: simulator context", ErrInvalidRequest)
	}
	if err := r.ItemSeed.Validate(); err != nil {
		return err
	}
	return validatePairs(r.PriorPairs)
}
func (r ClientRequest) Validate() error {
	if err := validateDialogue(r.Protocol, r.Identity, r.SimulatorMessage); err != nil {
		return err
	}
	return validatePairs(r.PriorPairs)
}

func validatePairs(pairs []TurnPair) error {
	if len(pairs) > maxPriorPairs {
		return fmt.Errorf("%w: prior pairs", ErrInvalidRequest)
	}
	for _, pair := range pairs {
		if !validText(pair.SimulatorMessage) || !validText(pair.ClientMessage) || pair.SimulatorMessage == "" || pair.ClientMessage == "" {
			return fmt.Errorf("%w: incomplete prior pair", ErrInvalidRequest)
		}
	}
	return nil
}
func validateDialogue(protocol string, identity Identity, message string) error {
	if !validProtocol(protocol) {
		return fmt.Errorf("%w: protocol", ErrUnsupportedProtocol)
	}
	if err := identity.ValidateDialogueTurn(); err != nil {
		return err
	}
	if !validText(message) {
		return fmt.Errorf("%w: message", ErrInvalidRequest)
	}
	return nil
}
func (r SimulatorResponse) ValidateFor(q SimulatorRequest) error {
	if !validProtocol(r.Protocol) {
		return fmt.Errorf("%w: protocol", ErrUnsupportedProtocol)
	}
	if r.Identity != q.Identity {
		return ErrIdentityMismatch
	}
	if !validText(r.Message) || !validText(r.StopReason) {
		return fmt.Errorf("%w: response", ErrInvalidRemote)
	}
	return nil
}
func (r ClientResponse) ValidateFor(q ClientRequest) error {
	if !validProtocol(r.Protocol) {
		return fmt.Errorf("%w: protocol", ErrUnsupportedProtocol)
	}
	if r.Identity != q.Identity {
		return ErrIdentityMismatch
	}
	if !validText(r.Message) {
		return fmt.Errorf("%w: response", ErrInvalidRemote)
	}
	return nil
}
func (r JudgeRequest) Validate() error {
	if !validProtocol(r.Protocol) {
		return fmt.Errorf("%w: protocol", ErrUnsupportedProtocol)
	}
	if err := r.Identity.ValidateJudge(); err != nil {
		return err
	}
	if !validText(r.Criterion) || !validText(r.ResponseProtocol) || !validText(r.ScoringProtocol) || r.Criterion == "" || r.ResponseProtocol == "" || r.ScoringProtocol == "" || len(r.Transcript) > 64 {
		return fmt.Errorf("%w: judge request", ErrInvalidRequest)
	}
	for _, v := range r.Transcript {
		if !validText(v) {
			return fmt.Errorf("%w: transcript", ErrInvalidRequest)
		}
	}
	return nil
}
func (r JudgeResponse) ValidateFor(q JudgeRequest) error {
	if !validProtocol(r.Protocol) {
		return fmt.Errorf("%w: protocol", ErrUnsupportedProtocol)
	}
	if r.Identity != q.Identity {
		return ErrIdentityMismatch
	}
	if !validID(r.Verdict.Code) || r.Verdict.Score < 0 || r.Verdict.Score > 100 {
		return fmt.Errorf("%w: verdict", ErrInvalidRemote)
	}
	return nil
}

func (r JudgeRequest) Clone() JudgeRequest {
	r.Transcript = append([]string(nil), r.Transcript...)
	return r
}

func (r SimulatorRequest) Clone() SimulatorRequest {
	r.ItemSeed = r.ItemSeed.Clone()
	r.PriorPairs = append([]TurnPair(nil), r.PriorPairs...)
	return r
}
func (r ClientRequest) Clone() ClientRequest {
	r.PriorPairs = append([]TurnPair(nil), r.PriorPairs...)
	return r
}

func SyntheticKey(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:8])
}

type Simulator interface {
	Simulate(context.Context, SimulatorRequest) (SimulatorResponse, error)
}
type ClientBot interface {
	Reply(context.Context, ClientRequest) (ClientResponse, error)
}
type Judge interface {
	Judge(context.Context, JudgeRequest) (JudgeResponse, error)
}

func SyntheticMessage(prefix, text string) string {
	return prefix + ":" + strings.ToLower(strings.TrimSpace(text))
}
