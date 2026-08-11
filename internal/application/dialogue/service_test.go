package dialogue

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/profiles"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
	"github.com/google/uuid"
)

var testNow = time.Date(2026, 8, 11, 12, 0, 0, 0, time.UTC)

type loaderStub struct {
	value Context
	err   error
}

func (s loaderStub) LoadDialogueContext(context.Context, queue.Lease) (Context, error) {
	return s.value, s.err
}

type commitSpy struct {
	calls  []Success
	err    error
	events *[]string
}

func (s *commitSpy) CommitDialogue(_ context.Context, value Success) error {
	if s.events != nil {
		*s.events = append(*s.events, "commit")
	}
	s.calls = append(s.calls, value)
	return s.err
}

type idStub struct {
	values []uuid.UUID
	errAt  int
	calls  int
}

func (s *idStub) NewID() (uuid.UUID, error) {
	s.calls++
	if s.errAt == s.calls {
		return uuid.Nil, errors.New("id")
	}
	return s.values[s.calls-1], nil
}

type clockStub struct{ value time.Time }

func (s clockStub) Now() time.Time { return s.value }

type inferenceSpy struct {
	sim         []inference.SimulatorRequest
	client      []inference.ClientRequest
	stopAt      int
	stopReason  string
	simErr      error
	clientErrAt int
	clientErr   error
	message     string
	events      *[]string
}

func (s *inferenceSpy) Simulate(_ context.Context, request inference.SimulatorRequest) (inference.SimulatorResponse, error) {
	if s.events != nil {
		*s.events = append(*s.events, "sim")
	}
	s.sim = append(s.sim, request.Clone())
	if s.simErr != nil {
		return inference.SimulatorResponse{}, s.simErr
	}
	stop := ""
	if request.Identity.Turn == s.stopAt {
		stop = s.stopReason
	}
	message := s.message
	if message == "" {
		message = "sim"
	}
	return inference.SimulatorResponse{Protocol: request.Protocol, Identity: request.Identity, Message: message, StopReason: stop}, nil
}
func (s *inferenceSpy) Reply(_ context.Context, request inference.ClientRequest) (inference.ClientResponse, error) {
	if s.events != nil {
		*s.events = append(*s.events, "client")
	}
	s.client = append(s.client, request.Clone())
	if request.Identity.Turn == s.clientErrAt {
		return inference.ClientResponse{}, s.clientErr
	}
	message := s.message
	if message == "" {
		message = "client"
	}
	return inference.ClientResponse{Protocol: request.Protocol, Identity: request.Identity, Message: message}, nil
}

func TestServiceBuildsCompletePairsWithStableIdentity(t *testing.T) {
	lease, loaded := validContext(t, profileWithStop(t, 4))
	dialogueID, judgeID := uuid.New(), uuid.New()
	events := []string{}
	adapter := &inferenceSpy{stopAt: 3, stopReason: "complete", events: &events}
	committer := &commitSpy{events: &events}
	service := NewService(loaderStub{value: loaded}, committer, testSimulator(adapter), adapter, &idStub{values: []uuid.UUID{dialogueID, judgeID}}, clockStub{testNow})
	if err := service.Handle(context.Background(), lease); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if len(committer.calls) != 1 || committer.calls[0].DialogueID != dialogueID || committer.calls[0].JudgeTaskID != judgeID || committer.calls[0].StopReason != "complete" {
		t.Fatalf("success = %+v", committer.calls)
	}
	if !reflect.DeepEqual(events, []string{"sim", "client", "sim", "client", "sim", "client", "commit"}) {
		t.Fatalf("events = %v", events)
	}
	for index := range adapter.sim {
		if len(adapter.sim[index].PriorPairs) != index || len(adapter.client[index].PriorPairs) != index {
			t.Fatalf("turn %d prior history = %d/%d", index+1, len(adapter.sim[index].PriorPairs), len(adapter.client[index].PriorPairs))
		}
		if adapter.sim[index].Identity != adapter.client[index].Identity || adapter.sim[index].Identity.DialogueID != dialogueID.String() || adapter.sim[index].Identity.Turn != index+1 {
			t.Fatalf("turn %d identity mismatch", index+1)
		}
	}
	if adapter.sim[0].ClientMessage != "" || adapter.sim[1].ClientMessage != "client" {
		t.Fatalf("previous messages = %q/%q", adapter.sim[0].ClientMessage, adapter.sim[1].ClientMessage)
	}
}

func TestClientFailureDoesNotCommitIncompletePair(t *testing.T) {
	lease, loaded := validContext(t, profileWithStop(t, 4))
	adapter := &inferenceSpy{clientErrAt: 2, clientErr: inference.ErrRemoteFailure}
	committer := &commitSpy{}
	service := NewService(loaderStub{value: loaded}, committer, testSimulator(adapter), adapter, &idStub{values: []uuid.UUID{uuid.New(), uuid.New()}}, clockStub{testNow})
	err := service.Handle(context.Background(), lease)
	failure, ok := recovery.AsHandlerFailure(err)
	if !ok || failure.Retryability() != recovery.Retryable || len(committer.calls) != 0 || len(adapter.sim[1].PriorPairs) != 1 {
		t.Fatalf("failure/commits/history = %v/%d/%d", err, len(committer.calls), len(adapter.sim[1].PriorPairs))
	}
}

func TestStopPrecedenceAndCapAfterCompletePair(t *testing.T) {
	for _, test := range []struct {
		name         string
		stopAt       int
		reason, want domain.StopReason
	}{
		{name: "simulator wins at cap", stopAt: 1, reason: "complete", want: "complete"},
		{name: "cap", want: domain.StopReasonTurnCap},
	} {
		t.Run(test.name, func(t *testing.T) {
			lease, loaded := validContext(t, profileWithStop(t, 1))
			adapter := &inferenceSpy{stopAt: test.stopAt, stopReason: string(test.reason)}
			committer := &commitSpy{}
			service := NewService(loaderStub{value: loaded}, committer, testSimulator(adapter), adapter, &idStub{values: []uuid.UUID{uuid.New(), uuid.New()}}, clockStub{testNow})
			if err := service.Handle(context.Background(), lease); err != nil {
				t.Fatalf("Handle() = %v", err)
			}
			if len(adapter.client) != 1 || committer.calls[0].CompletedPairs != 1 || committer.calls[0].StopReason != test.want {
				t.Fatalf("success = %+v", committer.calls[0])
			}
		})
	}
}

func TestContextMismatchAndIDFailurePrecedeExternalCalls(t *testing.T) {
	lease, loaded := validContext(t, profileWithStop(t, 1))
	loaded.LeaseToken++
	adapter := &inferenceSpy{}
	service := NewService(loaderStub{value: loaded}, &commitSpy{}, testSimulator(adapter), adapter, &idStub{values: []uuid.UUID{uuid.New(), uuid.New()}}, clockStub{testNow})
	if failure, ok := recovery.AsHandlerFailure(service.Handle(context.Background(), lease)); !ok || failure.Retryability() != recovery.Permanent || len(adapter.sim) != 0 {
		t.Fatalf("context mismatch was not permanent/pre-call")
	}
	lease, loaded = validContext(t, profileWithStop(t, 1))
	ids := &idStub{values: []uuid.UUID{uuid.New()}, errAt: 1}
	service = NewService(loaderStub{value: loaded}, &commitSpy{}, testSimulator(adapter), adapter, ids, clockStub{testNow})
	if err := service.Handle(context.Background(), lease); !errors.Is(err, ErrStorage) || len(adapter.sim) != 0 {
		t.Fatalf("ID failure = %v", err)
	}
}

func TestUnsupportedAuthoritativeSimulatorModeIsPermanent(t *testing.T) {
	profile := profiles.SyntheticEchoProfile()
	unsupported, err := domain.NewRunProfile(
		profile.Identity(), profile.Scenario(),
		domain.SimulatorSpec{Mode: "http", Configuration: profile.Simulator().Configuration},
		profile.Judge(), profile.StopPolicy(), profile.ProtocolVersions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	lease, loaded := validContext(t, unsupported)
	adapter := &inferenceSpy{}
	service := NewService(loaderStub{value: loaded}, &commitSpy{}, testSimulator(adapter), adapter, &idStub{values: []uuid.UUID{uuid.New(), uuid.New()}}, clockStub{testNow})
	failure, ok := recovery.AsHandlerFailure(service.Handle(context.Background(), lease))
	if !ok || failure.Retryability() != recovery.Permanent || len(adapter.sim) != 0 {
		t.Fatalf("unsupported mode outcome = %v, calls=%d", failure, len(adapter.sim))
	}
}

func TestInferenceFailureClassification(t *testing.T) {
	for _, test := range []struct {
		err  error
		want recovery.Retryability
	}{
		{inference.ErrTimeout, recovery.Retryable}, {inference.ErrRemoteFailure, recovery.Retryable},
		{inference.ErrInvalidRemote, recovery.Permanent}, {inference.ErrIdentityMismatch, recovery.Permanent},
	} {
		failure, ok := recovery.AsHandlerFailure(classifyInference(test.err))
		if !ok || failure.Retryability() != test.want {
			t.Fatalf("classify(%v) = %v", test.err, failure)
		}
	}
}

func TestOversizedTranscriptIsPermanentAndNotCommitted(t *testing.T) {
	lease, loaded := validContext(t, profileWithStop(t, 5))
	adapter := &inferenceSpy{message: string(bytes.Repeat([]byte("x"), 8<<10))}
	committer := &commitSpy{}
	service := NewService(loaderStub{value: loaded}, committer, testSimulator(adapter), adapter, &idStub{values: []uuid.UUID{uuid.New(), uuid.New()}}, clockStub{testNow})
	failure, ok := recovery.AsHandlerFailure(service.Handle(context.Background(), lease))
	if !ok || failure.Retryability() != recovery.Permanent || len(committer.calls) != 0 {
		t.Fatalf("oversized outcome = %v, commits=%d", failure, len(committer.calls))
	}
}

func TestTranscriptCanonicalDigestIsDeterministic(t *testing.T) {
	pairs := []TranscriptPair{{Turn: 1, SimulatorMessage: "s", ClientMessage: "c"}}
	first, _ := NewTranscript(pairs)
	second, _ := NewTranscript(pairs)
	a, da, err := first.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	b, db, err := second.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) || da != db || string(a) != `{"schema":"dialogue-transcript/v1","pairs":[{"turn":1,"simulator_message":"s","client_message":"c"}]}` {
		t.Fatalf("canonical = %s", a)
	}
}

func testSimulator(adapter inference.Simulator) StaticSimulatorResolver {
	return StaticSimulatorResolver{Mode: "deterministic", Simulator: adapter}
}

func validContext(t *testing.T, profile domain.RunProfile) (queue.Lease, Context) {
	t.Helper()
	snapshot, err := profiles.MarshalSnapshot(profile)
	if err != nil {
		t.Fatal(err)
	}
	lease := queue.Lease{TaskID: uuid.New(), RunID: uuid.New(), RunItemID: uuid.New(), Kind: queue.Dialogue, WorkerID: "worker", Token: 1, Attempt: 1, StartedAt: testNow.Add(-time.Second), ExpiresAt: testNow.Add(time.Minute)}
	identity := profile.Identity()
	return lease, Context{TaskID: lease.TaskID, TaskKind: queue.Dialogue, TaskStatus: domain.TaskLeased, RunID: lease.RunID, RunStatus: domain.RunRunning, RunItemID: lease.RunItemID, ItemStatus: domain.ItemPending, ProfileKey: string(identity.Key), ProfileVersion: string(identity.Version), ProfileSnapshot: snapshot, ItemSeed: bytes.Repeat([]byte{1}, 32), LeasedWorker: lease.WorkerID, LeaseToken: lease.Token, LeaseExpiresAt: lease.ExpiresAt, Attempt: lease.Attempt}
}

func profileWithStop(t *testing.T, cap uint64) domain.RunProfile {
	t.Helper()
	base := profiles.SyntheticEchoProfile()
	stop, err := domain.NewStopPolicy(cap, []domain.StopReason{"complete"})
	if err != nil {
		t.Fatal(err)
	}
	profile, err := domain.NewRunProfile(base.Identity(), base.Scenario(), base.Simulator(), base.Judge(), stop, base.ProtocolVersions())
	if err != nil {
		t.Fatal(err)
	}
	return profile
}
