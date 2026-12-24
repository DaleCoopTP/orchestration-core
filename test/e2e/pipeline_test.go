//go:build e2e

package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	appfinal "github.com/DaleCoopTP/orchestration-core/internal/application/finalization"
	"github.com/DaleCoopTP/orchestration-core/internal/domain"
	"github.com/google/uuid"
)

func TestStagedProductionRoleHandoffs(t *testing.T) {
	s := newStack(t, "pass", "pass")
	s.start("postgres", "migrate", "api", "dummybot", "worker-dialogue")
	runID := s.createRun()

	s.wait("dialogue done with judge pending", 15*time.Second, func() (bool, error) {
		status := s.status(runID)
		return status.Status == domain.RunRunning && status.ItemCounts.DialogueDone == 1 &&
			status.DialogueTaskCounts.Done == 1 && status.JudgeTaskCounts.Pending == 1, nil
	})
	dialogue, err := s.task(runID, "dialogue")
	if err != nil || dialogue.Status != "done" || value(dialogue.TerminalWorker) != "e2e-dialogue" {
		t.Fatalf("phase A dialogue task = %+v, error=%v", dialogue, err)
	}
	judge, err := s.task(runID, "judge")
	if err != nil || judge.Status != "pending" || judge.Attempts != 0 || judge.LeaseToken != 0 {
		t.Fatalf("phase A judge task = %+v, error=%v", judge, err)
	}
	s.assertResultNotReady(runID)

	s.start("worker-judge")
	s.wait("judge done without finalization", 15*time.Second, func() (bool, error) {
		status := s.status(runID)
		return status.Status == domain.RunRunning && status.ItemCounts.Scored == 1 &&
			status.JudgeTaskCounts.Done == 1, nil
	})
	judge, err = s.task(runID, "judge")
	if err != nil || judge.Status != "done" || value(judge.TerminalWorker) != "e2e-judge" {
		t.Fatalf("phase B judge task = %+v, error=%v", judge, err)
	}
	counts, err := s.artifacts(runID)
	if err != nil || counts != (artifactCounts{Dialogues: 1, JudgeTasks: 1, Evaluations: 1}) {
		t.Fatalf("phase B artifacts = %+v, error=%v", counts, err)
	}
	s.assertResultNotReady(runID)

	s.start("worker-maintenance")
	s.wait("maintenance finalization", 15*time.Second, func() (bool, error) {
		return s.status(runID).Status == domain.RunCompleted, nil
	})
	assertPassResult(t, s.result(runID), runID)
	counts, err = s.artifacts(runID)
	if err != nil || counts.Results != 1 {
		t.Fatalf("phase C result rows = %+v, error=%v", counts, err)
	}
	if !s.serviceReady("worker-maintenance") {
		t.Fatal("maintenance process is not operational after finalization")
	}
}

func TestLastJudgeCompletesRunWithoutMaintenance(t *testing.T) {
	s := newStack(t, "pass", "pass")
	s.env = append(s.env, "E2E_FINALIZE_ON_COMPLETION=true")
	s.start("postgres", "migrate", "api", "dummybot", "worker-dialogue", "worker-judge")
	runID := s.createRun()
	s.wait("completion by the judge worker", 15*time.Second, func() (bool, error) {
		return s.status(runID).Status == domain.RunCompleted, nil
	})
	assertPassResult(t, s.result(runID), runID)
}

func TestDomainFailIsCompletedBusinessOutcome(t *testing.T) {
	s := newStack(t, "pass", "fail")
	startProductionStack(s)
	runID := s.createRun()
	s.wait("domain fail completion", 15*time.Second, func() (bool, error) {
		return s.status(runID).Status == domain.RunCompleted, nil
	})
	result := s.result(runID)
	if result.Schema != appfinal.SummarySchemaV1 || result.TerminalStatus != domain.RunCompleted ||
		result.Counts.Evaluated != 1 || result.Counts.Fail != 1 || result.Counts.Pass != 0 ||
		result.Counts.TechnicalFailed != 0 || result.PassRateBasisPoints == nil || *result.PassRateBasisPoints != 0 {
		t.Fatalf("domain fail result = %+v", result)
	}
	judge, err := s.task(runID, "judge")
	if err != nil || judge.Status != "done" {
		t.Fatalf("domain fail judge task = %+v, error=%v", judge, err)
	}
}

func TestRetryOnceRepeatsExternalWorkAndPersistsOnce(t *testing.T) {
	s := newStack(t, "retry_once", "pass")
	startProductionStack(s)
	runID := s.createRun()
	s.wait("retry then success", 15*time.Second, func() (bool, error) {
		return s.status(runID).Status == domain.RunCompleted, nil
	})
	dialogue, err := s.task(runID, "dialogue")
	if err != nil || dialogue.Status != "done" || dialogue.Attempts != 2 || dialogue.LeaseToken != 2 ||
		value(dialogue.TerminalWorker) != "e2e-dialogue" {
		t.Fatalf("retried dialogue task = %+v, error=%v", dialogue, err)
	}
	counts, err := s.artifacts(runID)
	if err != nil || counts != (artifactCounts{Dialogues: 1, JudgeTasks: 1, Evaluations: 1, Results: 1}) {
		t.Fatalf("retry artifacts = %+v, error=%v", counts, err)
	}
	assertPassResult(t, s.result(runID), runID)
}

func TestInvalidJudgeResponseIsSafeTechnicalFailure(t *testing.T) {
	requireFull(t)
	s := newStack(t, "pass", "invalid")
	startProductionStack(s)
	runID := s.createRun()
	s.wait("invalid judge terminal failure", 15*time.Second, func() (bool, error) {
		return s.status(runID).Status == domain.RunFailed, nil
	})
	judge, err := s.task(runID, "judge")
	if err != nil || judge.Status != "failed" || judge.Attempts != 1 || value(judge.ErrorStage) != "judge" || value(judge.ErrorCode) != "invalid_response" {
		t.Fatalf("invalid judge task = %+v, error=%v", judge, err)
	}
	counts, err := s.artifacts(runID)
	if err != nil || counts.Evaluations != 0 || counts.Dialogues != 1 || counts.Results != 1 {
		t.Fatalf("invalid judge artifacts = %+v, error=%v", counts, err)
	}
	result := s.result(runID)
	if result.TerminalStatus != domain.RunFailed || result.Counts.TechnicalFailed != 1 || result.Counts.Evaluated != 0 {
		t.Fatalf("invalid judge result = %+v", result)
	}
	public, _ := json.Marshal(result)
	for _, forbidden := range []string{`"verdict":{"code":"pass","score":0}`, `"score":0`} {
		if strings.Contains(string(public), forbidden) {
			t.Fatalf("invalid provider response leaked through %q", forbidden)
		}
	}
	s.assertRawLogsExclude(map[string]string{
		"invalid-provider-body": `"code":"pass","score":0`,
		"database-credential":   e2eDBPassword,
		"API-key":               e2eAPIKey,
		"transcript-field":      `"transcript"`,
		"validated-response":    `"validated_response"`,
	})
}

func TestRetryExhaustionDeadLettersWithoutArtifacts(t *testing.T) {
	requireFull(t)
	s := newStack(t, "always_retryable", "pass")
	startProductionStack(s)
	runID := s.createRun()
	s.wait("dead letter finalization", 15*time.Second, func() (bool, error) {
		return s.status(runID).Status == domain.RunFailed, nil
	})
	dialogue, err := s.task(runID, "dialogue")
	if err != nil || dialogue.Status != "dead_letter" || dialogue.Attempts != dialogue.MaxAttempts ||
		dialogue.Attempts != 3 || dialogue.LeaseToken != 3 {
		t.Fatalf("dead-letter task = %+v, error=%v", dialogue, err)
	}
	counts, err := s.artifacts(runID)
	if err != nil || counts.Dialogues != 0 || counts.JudgeTasks != 0 || counts.Evaluations != 0 || counts.Results != 1 {
		t.Fatalf("dead-letter artifacts = %+v, error=%v", counts, err)
	}
	result := s.result(runID)
	if result.TerminalStatus != domain.RunFailed || result.Counts.DeadLetter != 1 || result.Counts.TechnicalFailed != 1 {
		t.Fatalf("dead-letter result = %+v", result)
	}
	s.assertRawLogsExclude(map[string]string{
		"provider-body":       "synthetic unavailable",
		"database-credential": e2eDBPassword,
		"API-key":             e2eAPIKey,
	})
}

func TestCrashRecoveryRequiresMaintenanceReaper(t *testing.T) {
	requireFull(t)
	s := newStack(t, "block_until_cancelled", "pass")
	s.start("postgres", "migrate", "api", "dummybot", "worker-dialogue")
	runID := s.createRun()
	var crashed taskProbe
	s.wait("dialogue lease blocked in provider", 15*time.Second, func() (bool, error) {
		var err error
		crashed, err = s.task(runID, "dialogue")
		return err == nil && crashed.Status == "leased" && value(crashed.LeasedWorker) == "e2e-dialogue", err
	})
	s.kill("worker-dialogue")
	if state, code := s.containerState("worker-dialogue"); state != "exited" || code == 0 {
		t.Fatalf("crashed worker state = %s/%d", state, code)
	}
	stillLeased, err := s.task(runID, "dialogue")
	if err != nil || stillLeased.Status != "leased" || stillLeased.LeaseToken != crashed.LeaseToken {
		t.Fatalf("lease recovered without maintenance = %+v, error=%v", stillLeased, err)
	}
	s.forceSelectedLeaseExpired(crashed.ID)
	s.start("worker-maintenance")
	s.wait("maintenance requeues expired lease", 10*time.Second, func() (bool, error) {
		task, err := s.task(runID, "dialogue")
		return err == nil && task.Status == "pending" && task.Attempts == 1 && value(task.ErrorStage) == "queue", err
	})
	s.setEnv("E2E_DIALOGUE_WORKER_ID", "e2e-dialogue-restarted")
	s.start("worker-dialogue", "worker-judge")
	s.wait("pipeline completes after crashed role restart", 15*time.Second, func() (bool, error) {
		return s.status(runID).Status == domain.RunCompleted, nil
	})
	recovered, err := s.task(runID, "dialogue")
	if err != nil || recovered.Attempts != 2 || recovered.LeaseToken != 2 || value(recovered.TerminalWorker) != "e2e-dialogue-restarted" {
		t.Fatalf("recovered dialogue task = %+v, error=%v", recovered, err)
	}
	counts, err := s.artifacts(runID)
	if err != nil || counts != (artifactCounts{Dialogues: 1, JudgeTasks: 1, Evaluations: 1, Results: 1}) {
		t.Fatalf("crash recovery artifacts = %+v, error=%v", counts, err)
	}
}

func TestJudgeCrashNaturalExpiryRequiresMaintenanceReaper(t *testing.T) {
	requireFull(t)
	s := newStack(t, "pass", "block_until_cancelled")
	s.start("postgres", "migrate", "api", "dummybot", "worker-dialogue", "worker-judge")
	runID := s.createRun()
	var crashed taskProbe
	s.wait("judge lease blocked in provider", 15*time.Second, func() (bool, error) {
		var err error
		crashed, err = s.task(runID, "judge")
		return err == nil && crashed.Status == "leased" && crashed.LeaseExpiry != nil && value(crashed.LeasedWorker) == "e2e-judge", err
	})
	s.kill("worker-judge")
	s.wait("judge lease expires naturally without recovery", 8*time.Second, func() (bool, error) {
		task, err := s.task(runID, "judge")
		if err != nil || task.Status != "leased" || task.LeaseExpiry == nil {
			return false, err
		}
		now, err := s.databaseNow()
		return err == nil && !task.LeaseExpiry.After(now), err
	})
	stillLeased, err := s.task(runID, "judge")
	if err != nil || stillLeased.Status != "leased" || stillLeased.LeaseToken != crashed.LeaseToken {
		t.Fatalf("judge lease recovered without maintenance = %+v, error=%v", stillLeased, err)
	}
	s.start("worker-maintenance")
	s.wait("maintenance requeues naturally expired judge lease", 10*time.Second, func() (bool, error) {
		task, err := s.task(runID, "judge")
		return err == nil && task.Status == "pending" && task.Attempts == 1 && value(task.ErrorStage) == "queue", err
	})
	s.setEnv("E2E_JUDGE_WORKER_ID", "e2e-judge-restarted")
	s.start("worker-judge")
	s.wait("judge restart completes recovered pipeline", 15*time.Second, func() (bool, error) {
		return s.status(runID).Status == domain.RunCompleted, nil
	})
	recovered, err := s.task(runID, "judge")
	if err != nil || recovered.Attempts != 2 || recovered.LeaseToken != 2 || value(recovered.TerminalWorker) != "e2e-judge-restarted" {
		t.Fatalf("recovered judge task = %+v, error=%v", recovered, err)
	}
	counts, err := s.artifacts(runID)
	if err != nil || counts != (artifactCounts{Dialogues: 1, JudgeTasks: 1, Evaluations: 1, Results: 1}) {
		t.Fatalf("judge crash recovery artifacts = %+v, error=%v", counts, err)
	}
}

func TestGracefulRoleShutdownIsIsolatedAndRestartable(t *testing.T) {
	requireFull(t)
	s := newStack(t, "block_until_cancelled", "pass")
	startProductionStack(s)
	runID := s.createRun()
	var before taskProbe
	s.wait("active dialogue lease before sibling shutdown", 15*time.Second, func() (bool, error) {
		var err error
		before, err = s.task(runID, "dialogue")
		return err == nil && before.Status == "leased" && before.LeaseExpiry != nil, err
	})
	s.stop("worker-judge")
	if state, code := s.containerState("worker-judge"); state != "exited" || code != 0 {
		t.Fatalf("gracefully stopped judge state = %s/%d", state, code)
	}
	s.wait("dialogue heartbeat continues while judge is stopped", 5*time.Second, func() (bool, error) {
		current, err := s.task(runID, "dialogue")
		return err == nil && current.Status == "leased" && current.LeaseExpiry != nil && current.LeaseExpiry.After(*before.LeaseExpiry), err
	})
	s.wait("dialogue progresses while judge remains stopped", 15*time.Second, func() (bool, error) {
		status := s.status(runID)
		return status.ItemCounts.DialogueDone == 1 && status.JudgeTaskCounts.Pending == 1, nil
	})
	judge, err := s.task(runID, "judge")
	if err != nil || judge.Attempts != 0 || judge.Status != "pending" {
		t.Fatalf("stopped judge claimed work = %+v, error=%v", judge, err)
	}
	if !s.serviceReady("worker-dialogue") || !s.serviceReady("worker-maintenance") {
		t.Fatal("sibling worker readiness was lost after judge shutdown")
	}
	s.start("worker-judge")
	s.wait("judge restart restores pipeline progress", 15*time.Second, func() (bool, error) {
		return s.status(runID).Status == domain.RunCompleted, nil
	})
	assertPassResult(t, s.result(runID), runID)
}

func TestRuntimeWrongRoleClaimsAreRejected(t *testing.T) {
	requireFull(t)
	s := newStack(t, "pass", "pass")
	s.start("postgres", "migrate", "api", "dummybot", "worker-dialogue", "worker-judge")
	readyRun := s.createRun()
	s.wait("run ready for maintenance isolation proof", 15*time.Second, func() (bool, error) {
		status := s.status(readyRun)
		return status.Status == domain.RunRunning && status.ItemCounts.Scored == 1, nil
	})
	s.stop("worker-dialogue")
	s.stop("worker-judge")
	s.start("worker-maintenance")
	pendingRun := s.createRun()
	s.wait("maintenance finalizes without claiming dialogue", 15*time.Second, func() (bool, error) {
		pending, err := s.task(pendingRun, "dialogue")
		return err == nil && s.status(readyRun).Status == domain.RunCompleted && pending.Status == "pending" && pending.Attempts == 0, err
	})
	s.start("worker-judge")
	s.wait("judge polls its own empty queue without claiming dialogue", 5*time.Second, func() (bool, error) {
		metrics, err := s.metrics("worker-judge")
		pending, taskErr := s.task(pendingRun, "dialogue")
		if err != nil {
			return false, err
		}
		return taskErr == nil && strings.Contains(metrics, "orchestration_core_worker_claims_total") &&
			strings.Contains(metrics, `outcome="not_claimed"`) && pending.Status == "pending" && pending.Attempts == 0, taskErr
	})
	s.start("worker-dialogue")
	s.wait("correct roles restore pending run", 15*time.Second, func() (bool, error) {
		return s.status(pendingRun).Status == domain.RunCompleted, nil
	})
}

func TestConcurrentMaintenanceProducesOneResult(t *testing.T) {
	requireFull(t)
	s := newStack(t, "pass", "pass")
	s.start("postgres", "migrate", "api", "dummybot", "worker-dialogue", "worker-judge")
	runID := s.createRun()
	s.wait("terminal-ready run without maintenance", 15*time.Second, func() (bool, error) {
		status := s.status(runID)
		return status.Status == domain.RunRunning && status.ItemCounts.Scored == 1, nil
	})
	s.start("worker-maintenance", "e2e-maintenance-2")
	s.wait("one finalization contender completes", 15*time.Second, func() (bool, error) {
		return s.status(runID).Status == domain.RunCompleted, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var attempts int
	var token int64
	var digestBytes int
	var rows int
	err := s.database().QueryRow(ctx, `
		SELECT finalization_attempts,finalization_token,octet_length(final_digest),
			(SELECT count(*) FROM run_results WHERE run_id=$1)
		FROM runs WHERE id=$1
	`, runID).Scan(&attempts, &token, &digestBytes, &rows)
	if err != nil || attempts != 1 || token != 1 || digestBytes != 32 || rows != 1 {
		t.Fatalf("finalization identity = attempts=%d token=%d digest=%d rows=%d error=%v", attempts, token, digestBytes, rows, err)
	}
	if !s.serviceReady("worker-maintenance") || !s.serviceReady("e2e-maintenance-2") {
		t.Fatal("a finalization contender stopped being operational")
	}
}

func TestLocalAllRoleCompletesWithoutProductionPorts(t *testing.T) {
	requireFull(t)
	assertComposeRoleSeparation(t)
	s := newStack(t, "pass", "pass")
	s.start("postgres", "migrate", "api", "dummybot", "worker-all")
	runID := s.createRun()
	s.wait("local all-role completion", 15*time.Second, func() (bool, error) {
		return s.status(runID).Status == domain.RunCompleted, nil
	})
	for _, kind := range []string{"dialogue", "judge"} {
		task, err := s.task(runID, kind)
		if err != nil || task.Status != "done" || value(task.TerminalWorker) != "e2e-all" {
			t.Fatalf("all-role %s task = %+v, error=%v", kind, task, err)
		}
	}
	assertPassResult(t, s.result(runID), runID)
}

func assertComposeRoleSeparation(t *testing.T) {
	t.Helper()
	s := newStack(t, "pass", "pass")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defaultConfig, err := s.command(ctx, "docker", "compose", "-f", "compose.yaml", "config", "--format", "json")
	cancel()
	if err != nil {
		t.Fatalf("default compose config: %v", err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	overrideConfig, err := s.compose(ctx, "config", "--format", "json")
	cancel()
	if err != nil {
		t.Fatalf("E2E compose config: %v", err)
	}
	type service struct {
		Command []string `json:"command"`
		Ports   []any    `json:"ports"`
	}
	type config struct {
		Services map[string]service `json:"services"`
	}
	var production, local config
	if err := json.Unmarshal(defaultConfig, &production); err != nil {
		t.Fatalf("decode default compose: %v", err)
	}
	if err := json.Unmarshal(overrideConfig, &local); err != nil {
		t.Fatalf("decode E2E compose: %v", err)
	}
	if _, exists := production.Services["worker-all"]; exists {
		t.Fatal("default production Compose contains all-role service")
	}
	roles := map[string]string{"worker-dialogue": "--role=dialogue", "worker-judge": "--role=judge", "worker-maintenance": "--role=maintenance"}
	for name, command := range roles {
		if got := production.Services[name].Command; len(got) != 1 || got[0] != command {
			t.Fatalf("default %s command = %v", name, got)
		}
	}
	all, exists := local.Services["worker-all"]
	if !exists || len(all.Command) != 1 || all.Command[0] != "--role=all" || len(all.Ports) != 0 {
		t.Fatalf("local all-role service = %+v, exists=%t", all, exists)
	}
}

func startProductionStack(s *stack) {
	s.start("postgres", "migrate", "api", "dummybot", "worker-dialogue", "worker-judge", "worker-maintenance")
}

func assertPassResult(t *testing.T, result appfinal.Summary, runID uuid.UUID) {
	t.Helper()
	if result.Schema != appfinal.SummarySchemaV1 || result.RunID != runID.String() || result.TerminalStatus != domain.RunCompleted ||
		result.Counts.Samples != 1 || result.Counts.Evaluated != 1 || result.Counts.Pass != 1 ||
		result.Counts.Fail != 0 || result.Counts.TechnicalFailed != 0 || result.Counts.DeadLetter != 0 ||
		result.PassRateBasisPoints == nil || *result.PassRateBasisPoints != 10000 {
		t.Fatalf("pass result = %+v", result)
	}
}

func requireFull(t *testing.T) {
	t.Helper()
	if os.Getenv("E2E_FULL") != "1" {
		t.Skip("full deterministic E2E release gate")
	}
}

func value(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func Example_suiteSplit() {
	fmt.Println("make test-e2e: staged roles, domain fail, retry recovery")
	fmt.Println("make verify-e2e: short suite plus full deterministic failure and recovery matrix")
	// Output:
	// make test-e2e: staged roles, domain fail, retry recovery
	// make verify-e2e: short suite plus full deterministic failure and recovery matrix
}
