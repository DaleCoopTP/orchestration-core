//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	appdialogue "github.com/DaleCoopTP/orchestration-core/internal/application/dialogue"
	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/DaleCoopTP/orchestration-core/internal/profiles"
	"github.com/DaleCoopTP/orchestration-core/internal/queue"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type dialogueIDs struct {
	values []uuid.UUID
	index  int
}

func (s *dialogueIDs) NewID() (uuid.UUID, error) {
	value := s.values[s.index]
	s.index++
	return value, nil
}

type dialogueClock struct{ now time.Time }

func (c dialogueClock) Now() time.Time { return c.now }

type stoppingAdapters struct{ events *[]string }

func (a stoppingAdapters) Simulate(_ context.Context, q inference.SimulatorRequest) (inference.SimulatorResponse, error) {
	if a.events != nil {
		*a.events = append(*a.events, "simulator")
	}
	return inference.SimulatorResponse{Protocol: q.Protocol, Identity: q.Identity, Message: "simulator", StopReason: "synthetic_complete"}, nil
}
func (a stoppingAdapters) Reply(_ context.Context, q inference.ClientRequest) (inference.ClientResponse, error) {
	if a.events != nil {
		*a.events = append(*a.events, "client")
	}
	return inference.ClientResponse{Protocol: q.Protocol, Identity: q.Identity, Message: "client"}, nil
}

func assertDialogueProcessing(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	t.Run("dialogue success bundle is atomic and replayable", func(t *testing.T) {
		lease, now := prepareDialogueLease(t, ctx, pool, "dialogue-happy")
		store := pgstore.NewDialogueStore(pool)
		dialogueID, judgeID := uuid.New(), uuid.New()
		events := []string{}
		adapters := stoppingAdapters{&events}
		service := appdialogue.NewService(store, store, appdialogue.StaticSimulatorResolver{Mode: "deterministic", Simulator: adapters}, adapters, &dialogueIDs{values: []uuid.UUID{dialogueID, judgeID}}, dialogueClock{now.Add(time.Second)})
		if err := service.Handle(ctx, lease); err != nil {
			t.Fatalf("Handle() = %v", err)
		}
		events = append(events, "observed")
		var itemStatus, taskStatus string
		var terminalDigest, transcriptDigest []byte
		var judgeCount int
		if err := pool.QueryRow(ctx, `
			SELECT item.status, task.status, task.terminal_digest, dialogue.transcript_digest,
				(SELECT count(*) FROM tasks judge WHERE judge.kind='judge' AND judge.run_item_id=item.id)
			FROM run_items item JOIN tasks task ON task.run_item_id=item.id AND task.kind='dialogue'
			JOIN dialogues dialogue ON dialogue.dialogue_task_id=task.id WHERE task.id=$1
		`, lease.TaskID).Scan(&itemStatus, &taskStatus, &terminalDigest, &transcriptDigest, &judgeCount); err != nil {
			t.Fatal(err)
		}
		if itemStatus != "dialogue_done" || taskStatus != "done" || judgeCount != 1 || !bytes.Equal(terminalDigest, transcriptDigest) {
			t.Fatalf("bundle = %s/%s/%d", itemStatus, taskStatus, judgeCount)
		}
		if !reflect.DeepEqual(events, []string{"simulator", "client", "observed"}) {
			t.Fatalf("events = %v", events)
		}
	})

	t.Run("rollback leaves no partial effects", func(t *testing.T) {
		lease, now := prepareDialogueLease(t, ctx, pool, "dialogue-rollback")
		success := dialogueSuccess(t, lease, uuid.New(), lease.TaskID, now.Add(time.Second))
		if err := pgstore.NewDialogueStore(pool).CommitDialogue(ctx, success); !errors.Is(err, appdialogue.ErrIntegrity) {
			t.Fatalf("CommitDialogue() = %v", err)
		}
		assertDialogueBaseState(t, ctx, pool, lease, 0, 0)
	})

	t.Run("stale and expired leases cannot commit", func(t *testing.T) {
		lease, now := prepareDialogueLease(t, ctx, pool, "dialogue-fencing")
		store := pgstore.NewDialogueStore(pool)
		stale := lease
		stale.Token++
		if err := store.CommitDialogue(ctx, dialogueSuccess(t, stale, uuid.New(), uuid.New(), now.Add(time.Second))); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("stale commit = %v", err)
		}
		if _, err := pool.Exec(ctx, `UPDATE tasks SET lease_started_at = created_at, lease_expires_at = created_at + interval '1 microsecond' WHERE id = $1`, lease.TaskID); err != nil {
			t.Fatal(err)
		}
		if err := store.CommitDialogue(ctx, dialogueSuccess(t, lease, uuid.New(), uuid.New(), now)); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("expired commit = %v", err)
		}
		assertDialogueBaseState(t, ctx, pool, lease, 0, 0)
	})

	t.Run("concurrent duplicate has one semantic result and conflict is rejected", func(t *testing.T) {
		lease, now := prepareDialogueLease(t, ctx, pool, "dialogue-concurrent")
		store := pgstore.NewDialogueStore(pool)
		success := dialogueSuccess(t, lease, uuid.New(), uuid.New(), now.Add(time.Second))
		start := make(chan struct{})
		results := make(chan error, 2)
		var wg sync.WaitGroup
		for range 2 {
			wg.Add(1)
			go func() { defer wg.Done(); <-start; results <- store.CommitDialogue(ctx, success) }()
		}
		close(start)
		wg.Wait()
		close(results)
		for err := range results {
			if err != nil {
				t.Fatalf("duplicate commit = %v", err)
			}
		}
		assertDialogueBaseState(t, ctx, pool, lease, 1, 1)
		conflict := success
		conflict.DialogueID = uuid.New()
		if err := store.CommitDialogue(ctx, conflict); !errors.Is(err, appdialogue.ErrIntegrity) {
			t.Fatalf("conflicting replay = %v", err)
		}
		wrongIdentity := success
		wrongIdentity.Lease.RunID = uuid.New()
		if err := store.CommitDialogue(ctx, wrongIdentity); !errors.Is(err, appdialogue.ErrIntegrity) {
			t.Fatalf("wrong-identity replay = %v", err)
		}
	})
}

func prepareDialogueLease(t *testing.T, ctx context.Context, pool *pgxpool.Pool, worker string) (queue.Lease, time.Time) {
	t.Helper()
	resetQueueGraph(t, ctx, pool)
	runID, itemID, taskID := uuid.New(), uuid.New(), uuid.New()
	insertRunningRun(t, ctx, pool, runID.String(), "request-"+runID.String())
	snapshot, err := profiles.MarshalSnapshot(profiles.SyntheticEchoProfile())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `UPDATE runs SET profile_key='synthetic-echo', profile_version='1', profile_snapshot=$2 WHERE id=$1`, runID, snapshot); err != nil {
		t.Fatal(err)
	}
	insertPendingItem(t, ctx, pool, itemID.String(), runID.String(), 0, 0)
	insertPendingTask(t, ctx, pool, taskID.String(), "dialogue", runID.String(), itemID.String(), "")
	now := time.Now().UTC().Truncate(time.Microsecond)
	lease, found, err := pgstore.NewTaskQueue(pool).Claim(ctx, queue.ClaimRequest{Kind: queue.Dialogue, WorkerID: worker, Now: now, LeaseDuration: time.Minute})
	if err != nil || !found {
		t.Fatalf("claim = %t/%v", found, err)
	}
	return lease, now
}

func dialogueSuccess(t *testing.T, lease queue.Lease, dialogueID, judgeID uuid.UUID, completed time.Time) appdialogue.Success {
	t.Helper()
	transcript, err := appdialogue.NewTranscript([]appdialogue.TranscriptPair{{Turn: 1, SimulatorMessage: "simulator", ClientMessage: "client"}})
	if err != nil {
		t.Fatal(err)
	}
	encoded, digest, err := transcript.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	return appdialogue.Success{Lease: lease, DialogueID: dialogueID, JudgeTaskID: judgeID, TranscriptVersion: appdialogue.TranscriptVersionV1, Transcript: encoded, TranscriptDigest: digest, StopReason: "synthetic_complete", CompletedPairs: 1, CompletedAt: completed}
}

func assertDialogueBaseState(t *testing.T, ctx context.Context, pool *pgxpool.Pool, lease queue.Lease, wantDialogues, wantJudges int) {
	t.Helper()
	var status, itemStatus string
	var dialogues, judges int
	if err := pool.QueryRow(ctx, `SELECT task.status,item.status,(SELECT count(*) FROM dialogues WHERE run_item_id=item.id),(SELECT count(*) FROM tasks WHERE kind='judge' AND run_item_id=item.id) FROM tasks task JOIN run_items item ON item.id=task.run_item_id WHERE task.id=$1`, lease.TaskID).Scan(&status, &itemStatus, &dialogues, &judges); err != nil {
		t.Fatal(err)
	}
	if (wantDialogues == 0 && (status != "leased" || itemStatus != "pending")) || dialogues != wantDialogues || judges != wantJudges {
		t.Fatalf("state = %s/%s/%d/%d", status, itemStatus, dialogues, judges)
	}
}
