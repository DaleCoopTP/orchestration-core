package finalization

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"sort"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
)

type Summary struct {
	Schema              string           `json:"schema"`
	RunID               string           `json:"run_id"`
	TerminalStatus      domain.RunStatus `json:"terminal_status"`
	Profile             SummaryProfile   `json:"profile"`
	Reproducibility     Reproducibility  `json:"reproducibility"`
	Items               []SummaryItem    `json:"items"`
	Counts              SummaryCounts    `json:"counts"`
	PassRateBasisPoints *int             `json:"pass_rate_basis_points"`
	Failure             *SummaryFailure  `json:"failure,omitempty"`
}

type SummaryProfile struct {
	Key     string `json:"key"`
	Version string `json:"version"`
}

type Reproducibility struct {
	SeedEncoding   string `json:"seed_encoding"`
	SeedRoot       string `json:"seed_root"`
	ManifestDigest string `json:"manifest_digest"`
}

type SummaryFailure struct {
	Stage domain.FailureStage `json:"stage"`
	Code  domain.FailureCode  `json:"code"`
}

type SummaryItem struct {
	Ordinal          uint64            `json:"ordinal"`
	SampleIndex      uint64            `json:"sample_index"`
	ItemID           string            `json:"item_id"`
	Seed             string            `json:"seed"`
	Status           domain.ItemStatus `json:"status"`
	Verdict          *domain.Verdict   `json:"verdict,omitempty"`
	ScoreBasisPoints *int              `json:"score_basis_points,omitempty"`
	Failure          *SummaryFailure   `json:"failure,omitempty"`
}

type SummaryCounts struct {
	Samples         int `json:"samples"`
	Evaluated       int `json:"evaluated"`
	Pass            int `json:"pass"`
	Fail            int `json:"fail"`
	TechnicalFailed int `json:"technical_failed"`
	DeadLetter      int `json:"dead_letter"`
}

func BuildResult(snapshot Snapshot, forcedFailure *SafeFailure) (Result, error) {
	if snapshot.RunID == uuidNil || snapshot.Status != domain.RunAggregating || snapshot.ProfileKey == "" || snapshot.ProfileVersion == "" || len(snapshot.Items) == 0 {
		return Result{}, ErrInvalidSnapshot
	}
	items := append([]Item(nil), snapshot.Items...)
	sort.Slice(items, func(i, j int) bool { return items[i].Ordinal < items[j].Ordinal })
	if err := validateReproducibility(snapshot, items); err != nil && forcedFailure == nil {
		return Result{}, err
	}
	summary := Summary{
		Schema: SummarySchemaV1, RunID: snapshot.RunID.String(), Profile: SummaryProfile{Key: snapshot.ProfileKey, Version: snapshot.ProfileVersion},
		Reproducibility: Reproducibility{SeedEncoding: SeedEncodingV1, SeedRoot: encodeDigest(snapshot.SeedRoot), ManifestDigest: encodeDigest(snapshot.ManifestDigest)},
		Items:           make([]SummaryItem, 0, len(items)), Counts: SummaryCounts{Samples: len(items)},
	}
	if forcedFailure != nil {
		if forcedFailure.Validate() != nil || forcedFailure.Stage != domain.FailureStageFinalization {
			return Result{}, ErrInvalidSnapshot
		}
		summary.TerminalStatus = domain.RunFailed
		summary.Failure = &SummaryFailure{Stage: forcedFailure.Stage, Code: forcedFailure.Code}
	} else {
		summary.TerminalStatus = domain.RunCompleted
	}
	var previous uint64
	for index, item := range items {
		if item.ID == uuidNil || item.RunID != snapshot.RunID || (index > 0 && item.Ordinal <= previous) {
			return Result{}, ErrInvalidSnapshot
		}
		previous = item.Ordinal
		entry := SummaryItem{Ordinal: item.Ordinal, SampleIndex: item.SampleIndex, ItemID: item.ID.String(), Seed: encodeDigest(item.Seed), Status: item.Status}
		if err := validateItem(snapshot.RunID, item); err != nil {
			if forcedFailure == nil {
				return Result{}, err
			}
			summary.Counts.TechnicalFailed++
			summary.Items = append(summary.Items, entry)
			continue
		}
		if item.Status == domain.ItemScored {
			verdict := item.Evaluation.Verdict
			score := item.Evaluation.ScoreBasisPoints
			entry.Verdict, entry.ScoreBasisPoints = &verdict, &score
			summary.Counts.Evaluated++
			if verdict == domain.VerdictPass {
				summary.Counts.Pass++
			} else {
				summary.Counts.Fail++
			}
		} else {
			summary.TerminalStatus = domain.RunFailed
			summary.Counts.TechnicalFailed++
			entry.Failure = &SummaryFailure{Stage: item.Failure.Stage, Code: item.Failure.Code}
		}
		for _, task := range []*Task{item.DialogueTask, item.JudgeTask} {
			if task != nil && task.Status == domain.TaskDeadLetter {
				summary.Counts.DeadLetter++
			}
			if task != nil && (task.Status == domain.TaskFailed || task.Status == domain.TaskDeadLetter) {
				summary.TerminalStatus = domain.RunFailed
			}
		}
		summary.Items = append(summary.Items, entry)
	}
	if summary.Counts.Evaluated > 0 {
		rate := summary.Counts.Pass * 10000 / summary.Counts.Evaluated
		summary.PassRateBasisPoints = &rate
	}
	if summary.TerminalStatus == domain.RunFailed && summary.Failure == nil {
		failure := SummaryFailure{Stage: domain.FailureStageFinalization, Code: domain.FailureCode("technical_failure")}
		summary.Failure = &failure
	}
	canonical, err := json.Marshal(summary)
	if err != nil || len(canonical) > MaxSummaryBytes {
		return Result{}, ErrInvalidSnapshot
	}
	var decoded Summary
	if err := json.Unmarshal(canonical, &decoded); err != nil {
		return Result{}, ErrInvalidSnapshot
	}
	reencoded, err := json.Marshal(decoded)
	if err != nil || !bytes.Equal(canonical, reencoded) {
		return Result{}, ErrInvalidSnapshot
	}
	digest := sha256.Sum256(canonical)
	var failure *SafeFailure
	if summary.Failure != nil {
		failure = &SafeFailure{Stage: summary.Failure.Stage, Code: summary.Failure.Code}
	}
	return Result{RunID: snapshot.RunID, TerminalStatus: summary.TerminalStatus, SummaryVersion: SummarySchemaV1, Summary: canonical, Digest: digest, Failure: failure}, nil
}

func validateItem(runID [16]byte, item Item) error {
	if item.Status != domain.ItemScored && item.Status != domain.ItemFailed {
		return ErrInvalidSnapshot
	}
	for _, task := range []*Task{item.DialogueTask, item.JudgeTask} {
		if task == nil {
			continue
		}
		if task.ID == uuidNil || task.RunID != runID || task.RunItemID != item.ID || !task.Status.IsTerminal() {
			return ErrInvalidSnapshot
		}
		if (task.Status == domain.TaskFailed || task.Status == domain.TaskDeadLetter) && (task.Failure == nil || task.Failure.Validate() != nil) {
			return ErrInvalidSnapshot
		}
	}
	if item.Status == domain.ItemFailed {
		if item.Failure == nil || item.Failure.Validate() != nil {
			return ErrInvalidSnapshot
		}
		if item.Evaluation != nil {
			return ErrInvalidSnapshot
		}
		if item.DialogueTask == nil {
			return ErrInvalidSnapshot
		}
		if item.DialogueTask.Status == domain.TaskDone {
			if item.Dialogue == nil || item.JudgeTask == nil ||
				(item.JudgeTask.Status != domain.TaskFailed && item.JudgeTask.Status != domain.TaskDeadLetter) ||
				validateDialogue(runID, item) != nil {
				return ErrInvalidSnapshot
			}
		} else if item.Dialogue != nil || item.JudgeTask != nil {
			return ErrInvalidSnapshot
		}
		return nil
	}
	if item.Failure != nil || item.DialogueTask == nil || item.JudgeTask == nil || item.Dialogue == nil || item.Evaluation == nil ||
		item.DialogueTask.Kind != queue.Dialogue || item.JudgeTask.Kind != queue.Judge || item.DialogueTask.Status != domain.TaskDone || item.JudgeTask.Status != domain.TaskDone {
		return ErrInvalidSnapshot
	}
	if validateDialogue(runID, item) != nil {
		return ErrInvalidSnapshot
	}
	if item.JudgeTask.DialogueID == nil || *item.JudgeTask.DialogueID != item.Dialogue.ID || item.Evaluation.ID == uuidNil ||
		item.Evaluation.RunID != runID || item.Evaluation.RunItemID != item.ID || item.Evaluation.TaskID != item.JudgeTask.ID ||
		item.Evaluation.DialogueID != item.Dialogue.ID || item.Evaluation.ResponseDigest != item.JudgeTask.TerminalDigest || !item.Evaluation.Verdict.Valid() ||
		(item.Evaluation.Verdict == domain.VerdictPass && item.Evaluation.ScoreBasisPoints != 10000) ||
		(item.Evaluation.Verdict == domain.VerdictFail && item.Evaluation.ScoreBasisPoints != 0) {
		return ErrInvalidSnapshot
	}
	return nil
}

func validateDialogue(runID [16]byte, item Item) error {
	if item.Dialogue == nil || item.Dialogue.ID == uuidNil || item.Dialogue.RunID != runID || item.Dialogue.RunItemID != item.ID ||
		item.Dialogue.TaskID != item.DialogueTask.ID || item.Dialogue.SuccessfulAttempt != item.DialogueTask.Attempt ||
		item.Dialogue.TranscriptDigest != item.DialogueTask.TerminalDigest {
		return ErrInvalidSnapshot
	}
	return nil
}

func validateReproducibility(snapshot Snapshot, items []Item) error {
	identity := domain.ProfileIdentity{Key: domain.ProfileKey(snapshot.ProfileKey), Version: domain.ProfileVersion(snapshot.ProfileVersion)}
	entries := make([]domain.ManifestEntry, len(items))
	for index, item := range items {
		if item.Ordinal != uint64(index) {
			return ErrInvalidSnapshot
		}
		derived, err := domain.DeriveItemSeed(domain.SeedRoot(snapshot.SeedRoot), identity, item.SampleIndex)
		if err != nil || derived != domain.ItemSeed(item.Seed) {
			return ErrInvalidSnapshot
		}
		entries[index] = domain.ManifestEntry{SampleIndex: item.SampleIndex, Seed: derived}
	}
	manifest, err := domain.NewManifest(entries)
	if err != nil {
		return ErrInvalidSnapshot
	}
	digest, err := manifest.Digest()
	if err != nil || digest != domain.Digest(snapshot.ManifestDigest) {
		return ErrInvalidSnapshot
	}
	return nil
}

var uuidNil = [16]byte{}

func encodeDigest(value [32]byte) string { return base64.RawURLEncoding.EncodeToString(value[:]) }
