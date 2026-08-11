// Package replay provides a strict, in-memory synthetic response replay seam.
package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/DaleCoopTP/orchestration-core/internal/inference"
)

const SchemaV1 = "inference-replay/v1"

type File struct {
	Schema    string           `json:"schema"`
	Simulator []SimulatorEntry `json:"simulator"`
	Client    []ClientEntry    `json:"client"`
	Judge     []JudgeEntry     `json:"judge"`
}
type SimulatorEntry struct {
	Request  inference.SimulatorRequest  `json:"request"`
	Response inference.SimulatorResponse `json:"response"`
}
type ClientEntry struct {
	Request  inference.ClientRequest  `json:"request"`
	Response inference.ClientResponse `json:"response"`
}
type JudgeEntry struct {
	Request  inference.JudgeRequest  `json:"request"`
	Response inference.JudgeResponse `json:"response"`
}
type Adapters struct {
	simulator map[string]inference.SimulatorResponse
	client    map[string]inference.ClientResponse
	judge     map[string]inference.JudgeResponse
}

func Load(r io.Reader) (*Adapters, error) {
	data, err := io.ReadAll(io.LimitReader(r, (64<<10)+1))
	if err != nil {
		return nil, fmt.Errorf("%w: replay read", inference.ErrConfiguration)
	}
	if len(data) > 64<<10 {
		return nil, fmt.Errorf("%w: replay size", inference.ErrConfiguration)
	}
	var f File
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("%w: replay JSON", inference.ErrConfiguration)
	}
	if dec.Decode(&struct{}{}) != io.EOF {
		return nil, fmt.Errorf("%w: trailing replay JSON", inference.ErrConfiguration)
	}
	if f.Schema != SchemaV1 {
		return nil, fmt.Errorf("%w: replay schema", inference.ErrConfiguration)
	}
	a := &Adapters{map[string]inference.SimulatorResponse{}, map[string]inference.ClientResponse{}, map[string]inference.JudgeResponse{}}
	for _, e := range f.Simulator {
		if err := e.Request.Validate(); err != nil {
			return nil, err
		}
		if err := e.Response.ValidateFor(e.Request); err != nil {
			return nil, err
		}
		k := simKey(e.Request)
		if _, ok := a.simulator[k]; ok {
			return nil, fmt.Errorf("%w: duplicate replay key", inference.ErrConfiguration)
		}
		a.simulator[k] = e.Response
	}
	for _, e := range f.Client {
		if err := e.Request.Validate(); err != nil {
			return nil, err
		}
		if err := e.Response.ValidateFor(e.Request); err != nil {
			return nil, err
		}
		k := clientKey(e.Request)
		if _, ok := a.client[k]; ok {
			return nil, fmt.Errorf("%w: duplicate replay key", inference.ErrConfiguration)
		}
		a.client[k] = e.Response
	}
	for _, e := range f.Judge {
		if err := e.Request.Validate(); err != nil {
			return nil, err
		}
		if err := e.Response.ValidateFor(e.Request); err != nil {
			return nil, err
		}
		k := judgeKey(e.Request)
		if _, ok := a.judge[k]; ok {
			return nil, fmt.Errorf("%w: duplicate replay key", inference.ErrConfiguration)
		}
		a.judge[k] = e.Response
	}
	return a, nil
}
func (a *Adapters) Simulate(_ context.Context, q inference.SimulatorRequest) (inference.SimulatorResponse, error) {
	if err := q.Validate(); err != nil {
		return inference.SimulatorResponse{}, err
	}
	v, ok := a.simulator[simKey(q)]
	if !ok {
		return inference.SimulatorResponse{}, inference.ErrReplayMiss
	}
	return v, nil
}
func (a *Adapters) Reply(_ context.Context, q inference.ClientRequest) (inference.ClientResponse, error) {
	if err := q.Validate(); err != nil {
		return inference.ClientResponse{}, err
	}
	v, ok := a.client[clientKey(q)]
	if !ok {
		return inference.ClientResponse{}, inference.ErrReplayMiss
	}
	return v, nil
}
func (a *Adapters) Judge(_ context.Context, q inference.JudgeRequest) (inference.JudgeResponse, error) {
	if err := q.Validate(); err != nil {
		return inference.JudgeResponse{}, err
	}
	v, ok := a.judge[judgeKey(q)]
	if !ok {
		return inference.JudgeResponse{}, inference.ErrReplayMiss
	}
	return v, nil
}
func simKey(v inference.SimulatorRequest) string { return mustJSON(v) }
func clientKey(v inference.ClientRequest) string { return mustJSON(v) }
func judgeKey(v inference.JudgeRequest) string   { return mustJSON(v) }
func mustJSON(v any) string                      { b, _ := json.Marshal(v); return string(b) }
