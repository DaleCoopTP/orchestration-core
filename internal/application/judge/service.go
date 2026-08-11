package judge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	appdialogue "github.com/DaleCoopTP/orchestration-core/internal/application/dialogue"
	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/profiles"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
	"github.com/google/uuid"
)

var (
	ErrStorage             = errors.New("judge storage failure")
	ErrIntegrity           = errors.New("judge integrity conflict")
	ErrCommitIndeterminate = errors.New("judge commit outcome indeterminate")
)

type Context struct {
	TaskID                     uuid.UUID
	TaskKind                   queue.Kind
	TaskStatus                 domain.TaskStatus
	RunID                      uuid.UUID
	RunStatus                  domain.RunStatus
	RunItemID                  uuid.UUID
	ItemStatus                 domain.ItemStatus
	DialogueID                 uuid.UUID
	LeasedWorker               string
	LeaseToken                 uint64
	LeaseExpiresAt             time.Time
	Attempt                    int
	ProfileKey                 string
	ProfileVersion             string
	ProfileSnapshot            []byte
	DialogueRunID              uuid.UUID
	DialogueRunItemID          uuid.UUID
	TranscriptVersion          string
	Transcript                 []byte
	TranscriptDigest           [32]byte
	DialogueSuccessfulAttempt  int
	DialogueStopReason         domain.StopReason
	DialogueCompletedPairs     int
	DialogueCompletedAt        time.Time
	DialogueTaskID             uuid.UUID
	DialogueTaskStatus         domain.TaskStatus
	DialogueTaskAttempt        int
	DialogueTaskTerminalDigest [32]byte
	EvaluationExists           bool
}

type ContextLoader interface {
	LoadJudgeContext(context.Context, queue.Lease) (Context, error)
}

type Success struct {
	Lease             queue.Lease
	EvaluationID      uuid.UUID
	DialogueID        uuid.UUID
	ResponseVersion   string
	ValidatedResponse []byte
	ResponseDigest    [32]byte
	Verdict           string
	ScoreBasisPoints  int
	CompletedAt       time.Time
}

type Committer interface {
	CommitJudge(context.Context, Success) error
}

type IDSource interface{ NewID() (uuid.UUID, error) }
type Clock interface{ Now() time.Time }

type Service struct {
	loader    ContextLoader
	committer Committer
	adapter   inference.Judge
	ids       IDSource
	clock     Clock
}

func NewService(loader ContextLoader, committer Committer, adapter inference.Judge, ids IDSource, clock Clock) *Service {
	return &Service{loader: loader, committer: committer, adapter: adapter, ids: ids, clock: clock}
}

func (s *Service) Handle(ctx context.Context, lease queue.Lease) error {
	if s == nil || s.loader == nil || s.committer == nil || s.adapter == nil || s.ids == nil || s.clock == nil {
		return ErrStorage
	}
	now := s.clock.Now()
	if now.IsZero() {
		return fmt.Errorf("read processing clock: %w", ErrStorage)
	}
	loaded, err := s.loader.LoadJudgeContext(ctx, lease)
	if err != nil {
		return err
	}
	profile, transcript, err := validateContext(lease, loaded, now)
	if err != nil {
		return permanent("invalid_context")
	}
	judgeConfig := profile.Judge()
	request := inference.JudgeRequest{
		Protocol:         inference.ProtocolV1,
		Identity:         inference.Identity{RunID: loaded.RunID.String(), ItemID: loaded.RunItemID.String(), DialogueID: loaded.DialogueID.String(), Turn: 0},
		Criterion:        judgeConfig.Criterion,
		ResponseProtocol: judgeConfig.ResponseProtocol,
		ScoringProtocol:  judgeConfig.ScoringProtocol,
		Transcript:       flatten(transcript),
	}
	if err := request.Validate(); err != nil {
		return permanent("invalid_request")
	}
	response, err := s.adapter.Judge(ctx, request)
	if err != nil {
		return classifyInference(err)
	}
	_, verdict, score, encoded, digest, err := validateResponse(request, response)
	if err != nil {
		return permanent("invalid_response")
	}
	evaluationID, err := s.ids.NewID()
	if err != nil || evaluationID == uuid.Nil {
		return fmt.Errorf("generate evaluation identity: %w", ErrStorage)
	}
	completedAt := s.clock.Now()
	if completedAt.IsZero() {
		return fmt.Errorf("read completion clock: %w", ErrStorage)
	}
	err = s.committer.CommitJudge(ctx, Success{
		Lease: lease, EvaluationID: evaluationID, DialogueID: loaded.DialogueID,
		ResponseVersion: ResponseVersionV1, ValidatedResponse: encoded, ResponseDigest: digest,
		Verdict: verdict, ScoreBasisPoints: score, CompletedAt: completedAt,
	})
	if errors.Is(err, ErrIntegrity) {
		return permanent("integrity_conflict")
	}
	return err
}

func validateContext(lease queue.Lease, loaded Context, now time.Time) (domain.RunProfile, appdialogue.Transcript, error) {
	if lease.ValidateIdentity() != nil || lease.Kind != queue.Judge || lease.DialogueID == nil ||
		loaded.TaskID != lease.TaskID || loaded.TaskKind != queue.Judge || loaded.TaskStatus != domain.TaskLeased ||
		loaded.RunID != lease.RunID || loaded.RunItemID != lease.RunItemID || loaded.DialogueID != *lease.DialogueID ||
		loaded.RunStatus != domain.RunRunning || loaded.ItemStatus != domain.ItemDialogueDone ||
		loaded.LeasedWorker != lease.WorkerID || loaded.LeaseToken != lease.Token || loaded.Attempt != lease.Attempt ||
		!loaded.LeaseExpiresAt.After(now) || loaded.DialogueRunID != loaded.RunID || loaded.DialogueRunItemID != loaded.RunItemID ||
		loaded.DialogueTaskID == uuid.Nil || loaded.DialogueTaskStatus != domain.TaskDone || loaded.EvaluationExists ||
		loaded.TranscriptVersion != appdialogue.TranscriptVersionV1 || loaded.TranscriptDigest != loaded.DialogueTaskTerminalDigest {
		return domain.RunProfile{}, appdialogue.Transcript{}, ErrIntegrity
	}
	profile, err := profiles.UnmarshalSnapshot(loaded.ProfileSnapshot)
	if err != nil {
		return domain.RunProfile{}, appdialogue.Transcript{}, err
	}
	identity := profile.Identity()
	protocols := profile.ProtocolVersions()
	judgeConfig := profile.Judge()
	if string(identity.Key) != loaded.ProfileKey || string(identity.Version) != loaded.ProfileVersion ||
		protocols.ProfileSchema != "1" || protocols.Transcript != appdialogue.TranscriptVersionV1 ||
		protocols.JudgeRequest != "1" || protocols.JudgeReply != ResponseVersionV1 ||
		judgeConfig.ResponseProtocol != ResponseProtocolV1 || judgeConfig.ScoringProtocol != BinaryScoringProtocolV1 {
		return domain.RunProfile{}, appdialogue.Transcript{}, ErrIntegrity
	}
	transcript, _, digest, err := strictTranscript(loaded.Transcript)
	if err != nil || digest != loaded.TranscriptDigest || loaded.DialogueSuccessfulAttempt < 1 ||
		loaded.DialogueSuccessfulAttempt != loaded.DialogueTaskAttempt || loaded.DialogueCompletedPairs != len(transcript.Pairs) ||
		loaded.DialogueCompletedAt.IsZero() || validateStopMetadata(profile.StopPolicy(), loaded.DialogueStopReason, len(transcript.Pairs)) != nil {
		return domain.RunProfile{}, appdialogue.Transcript{}, ErrIntegrity
	}
	return profile, transcript, nil
}

func validateStopMetadata(policy domain.StopPolicy, reason domain.StopReason, completedPairs int) error {
	if completedPairs < 1 {
		return ErrIntegrity
	}
	simulatorReason := reason
	if reason == domain.StopReasonTurnCap {
		simulatorReason = ""
	}
	decision, err := policy.Resolve(uint64(completedPairs), simulatorReason)
	if err != nil || !decision.Stop || decision.Reason != reason {
		return ErrIntegrity
	}
	return nil
}

func strictTranscript(data []byte) (appdialogue.Transcript, []byte, [32]byte, error) {
	if len(data) == 0 || len(data) > appdialogue.MaxTranscriptBytes {
		return appdialogue.Transcript{}, nil, [32]byte{}, ErrIntegrity
	}
	var transcript appdialogue.Transcript
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&transcript); err != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return appdialogue.Transcript{}, nil, [32]byte{}, ErrIntegrity
	}
	canonical, digest, err := transcript.Canonical()
	return transcript, canonical, digest, err
}

func flatten(transcript appdialogue.Transcript) []string {
	messages := make([]string, 0, len(transcript.Pairs)*2)
	for _, pair := range transcript.Pairs {
		messages = append(messages, pair.SimulatorMessage, pair.ClientMessage)
	}
	return messages
}

func classifyInference(err error) error {
	if errors.Is(err, inference.ErrTimeout) || errors.Is(err, inference.ErrRemoteFailure) || errors.Is(err, context.DeadlineExceeded) {
		return retryable("inference_unavailable")
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, inference.ErrCancelled) {
		return fmt.Errorf("judge interrupted: %w", ErrStorage)
	}
	if errors.Is(err, inference.ErrResponseTooLarge) {
		return permanent("response_too_large")
	}
	return permanent("invalid_response")
}

func permanent(code domain.FailureCode) error {
	safe, _ := domain.NewSafeFailure(domain.FailureStageJudge, code)
	failure, _ := recovery.NewHandlerFailure(recovery.Permanent, safe)
	return failure
}

func retryable(code domain.FailureCode) error {
	safe, _ := domain.NewSafeFailure(domain.FailureStageJudge, code)
	failure, _ := recovery.NewHandlerFailure(recovery.Retryable, safe)
	return failure
}

func ResponseDigest(data []byte) [32]byte { return sha256.Sum256(data) }

type UUIDv7Source struct{}

func (UUIDv7Source) NewID() (uuid.UUID, error) { return uuid.NewV7() }

type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now() }
