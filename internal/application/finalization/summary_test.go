package finalization

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/google/uuid"
)

func TestBuildResultCompletedPassAndDomainFail(t *testing.T) {
	for _, verdict := range []domain.Verdict{domain.VerdictPass, domain.VerdictFail} {
		snapshot := validSnapshot(verdict)
		result, err := BuildResult(snapshot, nil)
		if err != nil {
			t.Fatalf("BuildResult(%s): %v", verdict, err)
		}
		if result.TerminalStatus != domain.RunCompleted || result.Failure != nil {
			t.Fatalf("result = %+v", result)
		}
		var summary Summary
		if err := json.Unmarshal(result.Summary, &summary); err != nil {
			t.Fatal(err)
		}
		if summary.Counts.Evaluated != 1 || summary.Counts.Pass+summary.Counts.Fail != 1 || summary.PassRateBasisPoints == nil {
			t.Fatalf("counts = %+v", summary.Counts)
		}
		wantRate := 10000
		if verdict == domain.VerdictFail {
			wantRate = 0
		}
		if *summary.PassRateBasisPoints != wantRate {
			t.Fatalf("rate = %d", *summary.PassRateBasisPoints)
		}
	}
}

func TestBuildResultMixedCountsOrderingAndDeterminism(t *testing.T) {
	first := validSnapshot(domain.VerdictPass)
	second := validSnapshot(domain.VerdictFail).Items[0]
	second.ID = uuid.MustParse("00000000-0000-0000-0000-000000000022")
	second.Ordinal, second.SampleIndex = 1, 1
	resetItemIdentity(&second, first.RunID)
	first.Items = append([]Item{second}, first.Items...)
	setReproducibility(&first)
	one, err := BuildResult(first, nil)
	if err != nil {
		t.Fatal(err)
	}
	two, err := BuildResult(first, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(one.Summary, two.Summary) || one.Digest != two.Digest {
		t.Fatal("canonical result is not deterministic")
	}
	var summary Summary
	if err := json.Unmarshal(one.Summary, &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Items[0].Ordinal != 0 || summary.Items[1].Ordinal != 1 || summary.Counts.Pass != 1 || summary.Counts.Fail != 1 || *summary.PassRateBasisPoints != 5000 {
		t.Fatalf("summary = %+v", summary)
	}
	if summary.Items[0].Seed != encodeDigest(first.Items[1].Seed) || summary.Items[1].Seed != encodeDigest(first.Items[0].Seed) {
		t.Fatalf("ordered seeds = %q/%q", summary.Items[0].Seed, summary.Items[1].Seed)
	}
}

func TestBuildResultFailedDeadLetterAndZeroEvaluated(t *testing.T) {
	snapshot := validSnapshot(domain.VerdictPass)
	item := &snapshot.Items[0]
	failure := &SafeFailure{Stage: domain.FailureStageJudge, Code: "retry_exhausted"}
	item.Status, item.Failure, item.Evaluation = domain.ItemFailed, failure, nil
	item.JudgeTask.Status, item.JudgeTask.Failure = domain.TaskDeadLetter, failure
	result, err := BuildResult(snapshot, nil)
	if err != nil {
		t.Fatal(err)
	}
	var summary Summary
	if err := json.Unmarshal(result.Summary, &summary); err != nil {
		t.Fatal(err)
	}
	if result.TerminalStatus != domain.RunFailed || summary.Counts.Evaluated != 0 || summary.Counts.TechnicalFailed != 1 || summary.Counts.DeadLetter != 1 || summary.PassRateBasisPoints != nil {
		t.Fatalf("summary = %+v", summary)
	}
}

func TestBuildResultRedactsPrivatePayloads(t *testing.T) {
	result, err := BuildResult(validSnapshot(domain.VerdictPass), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range [][]byte{[]byte("transcript"), []byte("validated_response"), []byte("criterion"), []byte("simulator"), []byte("credential"), []byte("provider")} {
		if bytes.Contains(result.Summary, forbidden) {
			t.Fatalf("summary contains %q", forbidden)
		}
	}
}

func validSnapshot(verdict domain.Verdict) Snapshot {
	runID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	itemID := uuid.MustParse("00000000-0000-0000-0000-000000000002")
	dialogueTaskID := uuid.MustParse("00000000-0000-0000-0000-000000000003")
	judgeTaskID := uuid.MustParse("00000000-0000-0000-0000-000000000004")
	dialogueID := uuid.MustParse("00000000-0000-0000-0000-000000000005")
	digestDialogue, digestJudge := [32]byte{1}, [32]byte{2}
	score := 0
	if verdict == domain.VerdictPass {
		score = 10000
	}
	snapshot := Snapshot{RunID: runID, Status: domain.RunAggregating, ProfileKey: "profile", ProfileVersion: "1", SeedRoot: [32]byte{3}, Items: []Item{{
		ID: itemID, RunID: runID, Ordinal: 0, SampleIndex: 0, Seed: [32]byte{5}, Status: domain.ItemScored,
		DialogueTask: &Task{ID: dialogueTaskID, Kind: queue.Dialogue, RunID: runID, RunItemID: itemID, Status: domain.TaskDone, Attempt: 1, TerminalDigest: digestDialogue},
		JudgeTask:    &Task{ID: judgeTaskID, Kind: queue.Judge, RunID: runID, RunItemID: itemID, DialogueID: &dialogueID, Status: domain.TaskDone, Attempt: 1, TerminalDigest: digestJudge},
		Dialogue:     &Dialogue{ID: dialogueID, RunID: runID, RunItemID: itemID, TaskID: dialogueTaskID, SuccessfulAttempt: 1, TranscriptDigest: digestDialogue},
		Evaluation:   &Evaluation{ID: uuid.MustParse("00000000-0000-0000-0000-000000000006"), RunID: runID, RunItemID: itemID, TaskID: judgeTaskID, DialogueID: dialogueID, ResponseDigest: digestJudge, Verdict: verdict, ScoreBasisPoints: score},
	}}}
	setReproducibility(&snapshot)
	return snapshot
}

func setReproducibility(snapshot *Snapshot) {
	identity := domain.ProfileIdentity{Key: domain.ProfileKey(snapshot.ProfileKey), Version: domain.ProfileVersion(snapshot.ProfileVersion)}
	entries := make([]domain.ManifestEntry, len(snapshot.Items))
	for index := range snapshot.Items {
		seed, err := domain.DeriveItemSeed(domain.SeedRoot(snapshot.SeedRoot), identity, snapshot.Items[index].SampleIndex)
		if err != nil {
			panic(err)
		}
		snapshot.Items[index].Seed = [32]byte(seed)
		entries[snapshot.Items[index].Ordinal] = domain.ManifestEntry{SampleIndex: snapshot.Items[index].SampleIndex, Seed: seed}
	}
	manifest, err := domain.NewManifest(entries)
	if err != nil {
		panic(err)
	}
	digest, err := manifest.Digest()
	if err != nil {
		panic(err)
	}
	snapshot.ManifestDigest = [32]byte(digest)
}

func resetItemIdentity(item *Item, runID uuid.UUID) {
	item.RunID = runID
	item.DialogueTask.RunID, item.DialogueTask.RunItemID = runID, item.ID
	item.JudgeTask.RunID, item.JudgeTask.RunItemID = runID, item.ID
	item.Dialogue.RunID, item.Dialogue.RunItemID = runID, item.ID
	item.Evaluation.RunID, item.Evaluation.RunItemID = runID, item.ID
}
