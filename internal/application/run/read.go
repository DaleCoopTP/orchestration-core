package run

import (
	"context"
	"encoding/json"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/google/uuid"
)

type ItemCounts struct {
	Pending      int `json:"pending"`
	DialogueDone int `json:"dialogue_done"`
	Scored       int `json:"scored"`
	Failed       int `json:"failed"`
}

type TaskCounts struct {
	Pending    int `json:"pending"`
	Leased     int `json:"leased"`
	Done       int `json:"done"`
	Failed     int `json:"failed"`
	DeadLetter int `json:"dead_letter"`
}

type Failure struct {
	Stage domain.FailureStage `json:"stage"`
	Code  domain.FailureCode  `json:"code"`
}

type Profile struct {
	Key     string `json:"key"`
	Version string `json:"version"`
}

type Status struct {
	RunID              uuid.UUID        `json:"id"`
	Status             domain.RunStatus `json:"status"`
	Profile            Profile          `json:"profile"`
	SampleCount        int              `json:"sample_count"`
	ItemCounts         ItemCounts       `json:"item_counts"`
	DialogueTaskCounts TaskCounts       `json:"dialogue_task_counts"`
	JudgeTaskCounts    TaskCounts       `json:"judge_task_counts"`
	CreatedAt          time.Time        `json:"created_at"`
	StartedAt          time.Time        `json:"started_at"`
	CompletedAt        *time.Time       `json:"completed_at,omitempty"`
	Failure            *Failure         `json:"failure,omitempty"`
}

type Reader interface {
	ReadStatus(context.Context, uuid.UUID) (Status, error)
	ReadResult(context.Context, uuid.UUID) (json.RawMessage, error)
}
