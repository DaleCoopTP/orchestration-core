package dialogue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/profiles"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/DaleCoopTP/orchestration-core/internal/recovery"
	"github.com/google/uuid"
)

const domainMaxTurnPairs = domain.MaxDialogueTurnPairsV1

var (
	ErrStorage             = errors.New("dialogue storage failure")
	ErrIntegrity           = errors.New("dialogue integrity conflict")
	ErrCommitIndeterminate = errors.New("dialogue commit outcome indeterminate")
)

type Context struct {
	TaskID          uuid.UUID
	TaskKind        queue.Kind
	TaskStatus      domain.TaskStatus
	RunID           uuid.UUID
	RunStatus       domain.RunStatus
	RunItemID       uuid.UUID
	ItemStatus      domain.ItemStatus
	ProfileKey      string
	ProfileVersion  string
	ProfileSnapshot []byte
	ItemSeed        []byte
	LeasedWorker    string
	LeaseToken      uint64
	LeaseExpiresAt  time.Time
	Attempt         int
	DialogueExists  bool
}

type ContextLoader interface {
	LoadDialogueContext(context.Context, queue.Lease) (Context, error)
}

type Success struct {
	Lease             queue.Lease
	DialogueID        uuid.UUID
	JudgeTaskID       uuid.UUID
	TranscriptVersion string
	Transcript        []byte
	TranscriptDigest  [32]byte
	StopReason        domain.StopReason
	CompletedPairs    int
	CompletedAt       time.Time
}

type Committer interface {
	CommitDialogue(context.Context, Success) error
}

type SimulatorResolver interface {
	ResolveSimulator(string) (inference.Simulator, bool)
}

type StaticSimulatorResolver struct {
	Mode      string
	Simulator inference.Simulator
}

func (r StaticSimulatorResolver) ResolveSimulator(mode string) (inference.Simulator, bool) {
	return r.Simulator, r.Simulator != nil && mode == r.Mode
}

type IDSource interface{ NewID() (uuid.UUID, error) }
type Clock interface{ Now() time.Time }

type Service struct {
	loader     ContextLoader
	committer  Committer
	simulators SimulatorResolver
	client     inference.ClientBot
	ids        IDSource
	clock      Clock
}

func NewService(loader ContextLoader, committer Committer, simulators SimulatorResolver, client inference.ClientBot, ids IDSource, clock Clock) *Service {
	return &Service{loader: loader, committer: committer, simulators: simulators, client: client, ids: ids, clock: clock}
}

func (s *Service) Handle(ctx context.Context, lease queue.Lease) error {
	if s == nil || s.loader == nil || s.committer == nil || s.simulators == nil || s.client == nil || s.ids == nil || s.clock == nil {
		return ErrStorage
	}
	now := s.clock.Now()
	if now.IsZero() {
		return fmt.Errorf("read processing clock: %w", ErrStorage)
	}
	loaded, err := s.loader.LoadDialogueContext(ctx, lease)
	if err != nil {
		return err
	}
	profile, err := validateContext(lease, loaded, now)
	if err != nil {
		return permanent("invalid_context")
	}
	simulator, supported := s.simulators.ResolveSimulator(profile.Simulator().Mode)
	if !supported || simulator == nil {
		return permanent("unsupported_simulator_mode")
	}
	dialogueID, err := s.ids.NewID()
	if err != nil || dialogueID == uuid.Nil {
		return fmt.Errorf("generate dialogue identity: %w", ErrStorage)
	}
	judgeTaskID, err := s.ids.NewID()
	if err != nil || judgeTaskID == uuid.Nil {
		return fmt.Errorf("generate judge task identity: %w", ErrStorage)
	}

	pairs, stopReason, err := s.turnLoop(ctx, loaded, profile, dialogueID, simulator)
	if err != nil {
		return err
	}
	transcript, err := NewTranscript(pairs)
	if err != nil {
		return permanent("invalid_transcript")
	}
	encoded, digest, err := transcript.Canonical()
	if err != nil {
		return permanent("transcript_too_large")
	}
	completedAt := s.clock.Now()
	if completedAt.IsZero() {
		return fmt.Errorf("read completion clock: %w", ErrStorage)
	}
	err = s.committer.CommitDialogue(ctx, Success{
		Lease: lease, DialogueID: dialogueID, JudgeTaskID: judgeTaskID,
		TranscriptVersion: TranscriptVersionV1, Transcript: encoded, TranscriptDigest: digest,
		StopReason: stopReason, CompletedPairs: len(pairs), CompletedAt: completedAt,
	})
	if errors.Is(err, ErrIntegrity) {
		return permanent("integrity_conflict")
	}
	return err
}

func validateContext(lease queue.Lease, loaded Context, now time.Time) (domain.RunProfile, error) {
	if lease.ValidateIdentity() != nil || lease.Kind != queue.Dialogue ||
		loaded.TaskID != lease.TaskID || loaded.TaskKind != queue.Dialogue || loaded.TaskStatus != domain.TaskLeased ||
		loaded.RunID != lease.RunID || loaded.RunStatus != domain.RunRunning || loaded.RunItemID != lease.RunItemID ||
		loaded.ItemStatus != domain.ItemPending || loaded.LeasedWorker != lease.WorkerID || loaded.LeaseToken != lease.Token ||
		!loaded.LeaseExpiresAt.After(now) || loaded.Attempt != lease.Attempt || loaded.DialogueExists || len(loaded.ItemSeed) != 32 {
		return domain.RunProfile{}, ErrIntegrity
	}
	profile, err := profiles.UnmarshalSnapshot(loaded.ProfileSnapshot)
	if err != nil {
		return domain.RunProfile{}, err
	}
	identity := profile.Identity()
	protocols := profile.ProtocolVersions()
	if string(identity.Key) != loaded.ProfileKey || string(identity.Version) != loaded.ProfileVersion ||
		protocols.ProfileSchema != "1" || protocols.DialogueRequest != "1" || protocols.DialogueReply != "1" || protocols.Transcript != TranscriptVersionV1 {
		return domain.RunProfile{}, ErrIntegrity
	}
	return profile, nil
}

func (s *Service) turnLoop(ctx context.Context, loaded Context, profile domain.RunProfile, dialogueID uuid.UUID, simulator inference.Simulator) ([]TranscriptPair, domain.StopReason, error) {
	policy := profile.StopPolicy()
	pairs := make([]TranscriptPair, 0, policy.MaxTurnPairs())
	prior := make([]inference.TurnPair, 0, policy.MaxTurnPairs())
	previousClient := ""
	for turn := 1; turn <= int(policy.MaxTurnPairs()); turn++ {
		identity := inference.Identity{RunID: loaded.RunID.String(), ItemID: loaded.RunItemID.String(), DialogueID: dialogueID.String(), Turn: turn}
		simulatorRequest := inference.SimulatorRequest{
			Protocol: inference.ProtocolV1, Identity: identity, Scenario: profile.Scenario().Specification,
			SimulatorConfig: profile.Simulator().Configuration, ItemSeed: inference.NewItemSeed(loaded.ItemSeed),
			PriorPairs: append([]inference.TurnPair(nil), prior...), ClientMessage: previousClient,
		}
		simulatorResponse, err := simulator.Simulate(ctx, simulatorRequest)
		if err != nil {
			return nil, "", classifyInference(err)
		}
		if err := simulatorResponse.ValidateFor(simulatorRequest); err != nil {
			return nil, "", permanent("invalid_simulator_response")
		}
		clientRequest := inference.ClientRequest{
			Protocol: inference.ProtocolV1, Identity: identity, SimulatorMessage: simulatorResponse.Message,
			PriorPairs: append([]inference.TurnPair(nil), prior...),
		}
		clientResponse, err := s.client.Reply(ctx, clientRequest)
		if err != nil {
			return nil, "", classifyInference(err)
		}
		if err := clientResponse.ValidateFor(clientRequest); err != nil {
			return nil, "", permanent("invalid_client_response")
		}
		pair := TranscriptPair{Turn: turn, SimulatorMessage: simulatorResponse.Message, ClientMessage: clientResponse.Message}
		pairs = append(pairs, pair)
		prior = append(prior, inference.TurnPair{SimulatorMessage: pair.SimulatorMessage, ClientMessage: pair.ClientMessage})
		previousClient = pair.ClientMessage
		decision, err := policy.Resolve(uint64(len(pairs)), domain.StopReason(simulatorResponse.StopReason))
		if err != nil {
			return nil, "", permanent("invalid_stop_reason")
		}
		if decision.Stop {
			return pairs, decision.Reason, nil
		}
	}
	return nil, "", permanent("invalid_stop_policy")
}

func classifyInference(err error) error {
	if errors.Is(err, inference.ErrTimeout) || errors.Is(err, inference.ErrRemoteFailure) || errors.Is(err, context.DeadlineExceeded) {
		return retryable("inference_unavailable")
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, inference.ErrCancelled) {
		return fmt.Errorf("inference interrupted: %w", ErrStorage)
	}
	return permanent("invalid_inference_response")
}

func permanent(code domain.FailureCode) error { return handlerFailure(recovery.Permanent, code) }
func retryable(code domain.FailureCode) error { return handlerFailure(recovery.Retryable, code) }
func handlerFailure(kind recovery.Retryability, code domain.FailureCode) error {
	safe, _ := domain.NewSafeFailure(domain.FailureStageDialogue, code)
	failure, _ := recovery.NewHandlerFailure(kind, safe)
	return failure
}

type UUIDv7Source struct{}

func (UUIDv7Source) NewID() (uuid.UUID, error) { return uuid.NewV7() }

type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now() }
