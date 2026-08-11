package dialogue

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"unicode/utf8"
)

const (
	TranscriptSchemaV1  = "dialogue-transcript/v1"
	TranscriptVersionV1 = "1"
	MaxTranscriptBytes  = 64 << 10
)

var ErrInvalidTranscript = errors.New("invalid dialogue transcript")

type Transcript struct {
	Schema string           `json:"schema"`
	Pairs  []TranscriptPair `json:"pairs"`
}

type TranscriptPair struct {
	Turn             int    `json:"turn"`
	SimulatorMessage string `json:"simulator_message"`
	ClientMessage    string `json:"client_message"`
}

func NewTranscript(pairs []TranscriptPair) (Transcript, error) {
	transcript := Transcript{Schema: TranscriptSchemaV1, Pairs: append([]TranscriptPair(nil), pairs...)}
	if err := transcript.Validate(); err != nil {
		return Transcript{}, err
	}
	return transcript, nil
}

func (t Transcript) Validate() error {
	if t.Schema != TranscriptSchemaV1 || len(t.Pairs) == 0 || len(t.Pairs) > int(domainMaxTurnPairs) {
		return ErrInvalidTranscript
	}
	for index, pair := range t.Pairs {
		if pair.Turn != index+1 || !validTranscriptMessage(pair.SimulatorMessage) || !validTranscriptMessage(pair.ClientMessage) {
			return ErrInvalidTranscript
		}
	}
	return nil
}

func validTranscriptMessage(message string) bool {
	return message != "" && len(message) <= 8<<10 && utf8.ValidString(message)
}

func (t Transcript) Canonical() ([]byte, [32]byte, error) {
	if err := t.Validate(); err != nil {
		return nil, [32]byte{}, err
	}
	encoded, err := json.Marshal(t)
	if err != nil || len(encoded) > MaxTranscriptBytes {
		return nil, [32]byte{}, ErrInvalidTranscript
	}
	return encoded, sha256.Sum256(encoded), nil
}
