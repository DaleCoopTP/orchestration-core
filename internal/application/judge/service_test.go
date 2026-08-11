package judge

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	appdialogue "github.com/DaleCoopTP/orchestration-core/internal/application/dialogue"
	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/profiles"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
	"github.com/google/uuid"
)

var judgeNow = time.Date(2026, 8, 11, 17, 0, 0, 0, time.UTC)

func TestAuthoritativeMismatchStopsBeforeAdapter(t *testing.T) {
	lease, loaded := validJudgeContext(t)
	loaded.DialogueCompletedPairs--
	adapter := &judgeSpy{}
	committer := &judgeCommitSpy{}
	service := NewService(judgeLoader{loaded}, committer, adapter, judgeIDs{uuid.New()}, judgeClock{judgeNow})
	failure, ok := recovery.AsHandlerFailure(service.Handle(context.Background(), lease))
	if !ok || failure.Retryability() != recovery.Permanent || len(adapter.requests) != 0 || len(committer.calls) != 0 {
		t.Fatalf("mismatch outcome = %v, calls=%d/%d", failure, len(adapter.requests), len(committer.calls))
	}
}

func TestJudgeRequestSeparatesTrustedConfigurationAndFlattensTranscript(t *testing.T) {
	lease, loaded := validJudgeContext(t)
	adapter := &judgeSpy{response: validResponse(lease, "pass", 100)}
	committer := &judgeCommitSpy{}
	service := NewService(judgeLoader{loaded}, committer, adapter, judgeIDs{uuid.New()}, judgeClock{judgeNow})
	if err := service.Handle(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	if len(adapter.requests) != 1 {
		t.Fatalf("adapter calls = %d", len(adapter.requests))
	}
	request := adapter.requests[0]
	want := []string{"sim-1", "client-1", "sim-2", "client-2"}
	if !equalStrings(request.Transcript, want) || request.Criterion != "synthetic_consistency_v1" ||
		request.ResponseProtocol != ResponseProtocolV1 || request.ScoringProtocol != BinaryScoringProtocolV1 {
		t.Fatalf("request = %#v", request)
	}
	for _, message := range request.Transcript {
		if message == request.Criterion || message == request.ResponseProtocol || message == request.ScoringProtocol {
			t.Fatal("trusted configuration was included in untrusted transcript")
		}
	}
}

func TestStrictBinaryScoringAndDomainFailSuccess(t *testing.T) {
	for _, test := range []struct {
		verdict     string
		wireScore   int
		basisPoints int
	}{
		{"pass", 100, 10000}, {"fail", 0, 0},
	} {
		lease, loaded := validJudgeContext(t)
		committer := &judgeCommitSpy{}
		adapter := &judgeSpy{response: validResponse(lease, test.verdict, test.wireScore)}
		service := NewService(judgeLoader{loaded}, committer, adapter, judgeIDs{uuid.New()}, judgeClock{judgeNow})
		if err := service.Handle(context.Background(), lease); err != nil {
			t.Fatalf("%s: %v", test.verdict, err)
		}
		if len(adapter.requests) != 1 || len(committer.calls) != 1 || committer.calls[0].Verdict != test.verdict ||
			committer.calls[0].ScoreBasisPoints != test.basisPoints {
			t.Fatalf("%s calls = %#v", test.verdict, committer.calls)
		}
	}
}

func TestMalformedVerdictScoreAndIdentityArePermanent(t *testing.T) {
	for _, mutate := range []func(*inference.JudgeResponse){
		func(response *inference.JudgeResponse) { response.Verdict.Code = "maybe" },
		func(response *inference.JudgeResponse) { response.Verdict.Score = 99 },
		func(response *inference.JudgeResponse) { response.Identity.ItemID = uuid.NewString() },
		func(response *inference.JudgeResponse) { response.Protocol = "inference/v2" },
	} {
		lease, loaded := validJudgeContext(t)
		response := validResponse(lease, "pass", 100)
		mutate(&response)
		committer := &judgeCommitSpy{}
		service := NewService(judgeLoader{loaded}, committer, &judgeSpy{response: response}, judgeIDs{uuid.New()}, judgeClock{judgeNow})
		failure, ok := recovery.AsHandlerFailure(service.Handle(context.Background(), lease))
		if !ok || failure.Retryability() != recovery.Permanent || len(committer.calls) != 0 {
			t.Fatalf("malformed response outcome = %v, commits=%d", failure, len(committer.calls))
		}
	}
}

func TestJudgeTransportClassification(t *testing.T) {
	for _, test := range []struct {
		err  error
		want recovery.Retryability
	}{
		{inference.ErrTimeout, recovery.Retryable},
		{inference.ErrRemoteFailure, recovery.Retryable},
		{inference.ErrResponseTooLarge, recovery.Permanent},
		{inference.ErrRemoteRejected, recovery.Permanent},
		{inference.ErrInvalidRemote, recovery.Permanent},
	} {
		lease, loaded := validJudgeContext(t)
		service := NewService(judgeLoader{loaded}, &judgeCommitSpy{}, &judgeSpy{err: test.err}, judgeIDs{uuid.New()}, judgeClock{judgeNow})
		failure, ok := recovery.AsHandlerFailure(service.Handle(context.Background(), lease))
		if !ok || failure.Retryability() != test.want {
			t.Fatalf("error %v classified as %v", test.err, failure)
		}
	}
}

func TestResponseDigestIsDeterministic(t *testing.T) {
	lease, loaded := validJudgeContext(t)
	response := validResponse(lease, "pass", 100)
	commits := make([]Success, 2)
	for index := range commits {
		committer := &judgeCommitSpy{}
		service := NewService(judgeLoader{loaded}, committer, &judgeSpy{response: response}, judgeIDs{uuid.New()}, judgeClock{judgeNow})
		if err := service.Handle(context.Background(), lease); err != nil {
			t.Fatal(err)
		}
		commits[index] = committer.calls[0]
	}
	if commits[0].ResponseDigest != commits[1].ResponseDigest || !bytes.Equal(commits[0].ValidatedResponse, commits[1].ValidatedResponse) {
		t.Fatal("validated response digest is not deterministic")
	}
}

func validJudgeContext(t *testing.T) (queue.Lease, Context) {
	t.Helper()
	profile := profiles.SyntheticEchoProfile()
	snapshot, err := profiles.MarshalSnapshot(profile)
	if err != nil {
		t.Fatal(err)
	}
	transcript, err := appdialogue.NewTranscript([]appdialogue.TranscriptPair{
		{Turn: 1, SimulatorMessage: "sim-1", ClientMessage: "client-1"},
		{Turn: 2, SimulatorMessage: "sim-2", ClientMessage: "client-2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded, digest, err := transcript.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	dialogueID := uuid.New()
	lease := queue.Lease{
		TaskID: uuid.New(), RunID: uuid.New(), RunItemID: uuid.New(), DialogueID: &dialogueID,
		Kind: queue.Judge, WorkerID: "judge-worker", Token: 1, Attempt: 1,
		StartedAt: judgeNow.Add(-time.Second), ExpiresAt: judgeNow.Add(time.Minute),
	}
	identity := profile.Identity()
	loaded := Context{
		TaskID: lease.TaskID, TaskKind: queue.Judge, TaskStatus: domain.TaskLeased,
		RunID: lease.RunID, RunStatus: domain.RunRunning, RunItemID: lease.RunItemID, ItemStatus: domain.ItemDialogueDone,
		DialogueID: dialogueID, LeasedWorker: lease.WorkerID, LeaseToken: lease.Token,
		LeaseExpiresAt: lease.ExpiresAt, Attempt: lease.Attempt,
		ProfileKey: string(identity.Key), ProfileVersion: string(identity.Version), ProfileSnapshot: snapshot,
		DialogueRunID: lease.RunID, DialogueRunItemID: lease.RunItemID,
		TranscriptVersion: appdialogue.TranscriptVersionV1, Transcript: encoded, TranscriptDigest: digest,
		DialogueSuccessfulAttempt: 1, DialogueStopReason: "synthetic_complete",
		DialogueCompletedPairs: 2, DialogueCompletedAt: judgeNow.Add(-time.Second),
		DialogueTaskID: uuid.New(), DialogueTaskStatus: domain.TaskDone, DialogueTaskAttempt: 1, DialogueTaskTerminalDigest: digest,
	}
	return lease, loaded
}

func validResponse(lease queue.Lease, verdict string, score int) inference.JudgeResponse {
	return inference.JudgeResponse{
		Protocol: inference.ProtocolV1,
		Identity: inference.Identity{RunID: lease.RunID.String(), ItemID: lease.RunItemID.String(), DialogueID: lease.DialogueID.String(), Turn: 0},
		Verdict:  inference.Verdict{Code: verdict, Score: score},
	}
}

type judgeLoader struct{ value Context }

func (l judgeLoader) LoadJudgeContext(context.Context, queue.Lease) (Context, error) {
	return l.value, nil
}

type judgeSpy struct {
	response inference.JudgeResponse
	err      error
	requests []inference.JudgeRequest
}

func (s *judgeSpy) Judge(_ context.Context, request inference.JudgeRequest) (inference.JudgeResponse, error) {
	s.requests = append(s.requests, request.Clone())
	return s.response, s.err
}

type judgeCommitSpy struct{ calls []Success }

func (s *judgeCommitSpy) CommitJudge(_ context.Context, success Success) error {
	success.ValidatedResponse = append([]byte(nil), success.ValidatedResponse...)
	s.calls = append(s.calls, success)
	return nil
}

type judgeIDs struct{ id uuid.UUID }

func (s judgeIDs) NewID() (uuid.UUID, error) {
	if s.id == uuid.Nil {
		return uuid.Nil, errors.New("id unavailable")
	}
	return s.id, nil
}

type judgeClock struct{ value time.Time }

func (c judgeClock) Now() time.Time { return c.value }

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
