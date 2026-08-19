//go:build e2e

package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appfinal "github.com/DaleCoopTP/orchestration-core/internal/application/finalization"
	runapp "github.com/DaleCoopTP/orchestration-core/internal/application/run"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	e2eAPIKey     = "local-only-e2e-api-key-0123456789abcdef"
	e2eDBPassword = "local-only-e2e-postgres-password"
	fixedSeed     = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
)

var projectSequence atomic.Uint64

func TestMain(m *testing.M) {
	started := time.Now()
	code := m.Run()
	fmt.Fprintf(os.Stderr, "E2E suite runtime: %s\n", time.Since(started).Round(time.Millisecond))
	os.Exit(code)
}

type stack struct {
	t       *testing.T
	root    string
	project string
	env     []string
	apiURL  string
	dbURL   string
	pool    *pgxpool.Pool
	runIDs  []uuid.UUID
}

func newStack(t *testing.T, clientScenario, judgeScenario string) *stack {
	t.Helper()
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve E2E source location")
	}
	root, err := filepath.Abs(filepath.Join(filepath.Dir(filename), "..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	prefix := os.Getenv("E2E_PROJECT_PREFIX")
	if prefix == "" {
		prefix = "orchestration-e2e-local"
	}
	if !strings.HasPrefix(prefix, "orchestration-e2e-") {
		t.Fatalf("unsafe E2E project prefix %q", prefix)
	}
	project := fmt.Sprintf("%s-%d-%d", prefix, os.Getpid(), projectSequence.Add(1))
	s := &stack{
		t: t, root: root, project: project,
		env: append(os.Environ(),
			"API_PORT=0", "API_ADMIN_PORT=0", "E2E_POSTGRES_PORT=0",
			"API_KEY="+e2eAPIKey, "POSTGRES_PASSWORD="+e2eDBPassword,
			"E2E_CLIENT_SCENARIO="+clientScenario, "E2E_JUDGE_SCENARIO="+judgeScenario,
		),
	}
	t.Cleanup(s.cleanup)
	return s
}

func (s *stack) composeArgs(args ...string) []string {
	base := []string{"compose", "-p", s.project, "-f", "compose.yaml", "-f", "test/e2e/compose.e2e.yaml"}
	return append(base, args...)
}

func (s *stack) command(ctx context.Context, name string, args ...string) ([]byte, error) {
	command := exec.CommandContext(ctx, name, args...)
	command.Dir = s.root
	command.Env = s.env
	return command.CombinedOutput()
}

func (s *stack) compose(ctx context.Context, args ...string) ([]byte, error) {
	return s.command(ctx, "docker", s.composeArgs(args...)...)
}

func (s *stack) mustCompose(timeout time.Duration, args ...string) []byte {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	output, err := s.compose(ctx, args...)
	if err != nil {
		s.t.Fatalf("compose %s: %v\n%s", strings.Join(args, " "), err, sanitize(output))
	}
	return output
}

func (s *stack) start(services ...string) {
	s.t.Helper()
	args := []string{"up", "--detach", "--wait", "--no-build"}
	args = append(args, services...)
	s.mustCompose(60*time.Second, args...)
	if contains(services, "api") {
		s.apiURL = "http://" + s.publishedAddress("api", "8080")
	}
	if contains(services, "postgres") || s.dbURL == "" {
		address := s.publishedAddress("postgres", "5432")
		s.dbURL = "postgres://orchestration:" + e2eDBPassword + "@" + address + "/orchestration?sslmode=disable"
	}
}

func (s *stack) publishedAddress(service, port string) string {
	s.t.Helper()
	output := strings.TrimSpace(string(s.mustCompose(10*time.Second, "port", service, port)))
	host, published, err := net.SplitHostPort(output)
	if err != nil || host != "127.0.0.1" {
		s.t.Fatalf("%s port is not an ephemeral loopback address: %q", service, output)
	}
	value, err := strconv.Atoi(published)
	if err != nil || value <= 0 {
		s.t.Fatalf("invalid published port for %s: %q", service, output)
	}
	return output
}

func (s *stack) database() *pgxpool.Pool {
	s.t.Helper()
	if s.pool != nil {
		return s.pool
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, s.dbURL)
	if err != nil {
		s.t.Fatalf("open E2E database probe: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		s.t.Fatalf("ping E2E database probe: %v", err)
	}
	s.pool = pool
	return pool
}

func (s *stack) createRun() uuid.UUID {
	s.t.Helper()
	key := fmt.Sprintf("e2e-%s-%d", s.project, len(s.runIDs)+1)
	body := fmt.Sprintf(`{"profile":{"key":"synthetic-echo","version":"1"},"sample_count":1,"seed":"%s"}`, fixedSeed)
	status, response := s.api(http.MethodPost, "/v1/runs", []byte(body), map[string]string{"Idempotency-Key": key, "Content-Type": "application/json"})
	if status != http.StatusAccepted {
		s.t.Fatalf("create run status = %d, body = %s", status, safePublicBody(response))
	}
	var created struct {
		ID uuid.UUID `json:"id"`
	}
	if err := json.Unmarshal(response, &created); err != nil || created.ID == uuid.Nil {
		s.t.Fatalf("decode create response: %v", err)
	}
	s.runIDs = append(s.runIDs, created.ID)
	return created.ID
}

func (s *stack) api(method, path string, body []byte, headers map[string]string) (int, []byte) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, s.apiURL+path, bytes.NewReader(body))
	if err != nil {
		s.t.Fatalf("create API request: %v", err)
	}
	request.Header.Set("X-API-Key", e2eAPIKey)
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		s.t.Fatalf("call API: %v", err)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 512<<10))
	if err != nil {
		s.t.Fatalf("read API response: %v", err)
	}
	return response.StatusCode, payload
}

func (s *stack) status(runID uuid.UUID) runapp.Status {
	s.t.Helper()
	code, body := s.api(http.MethodGet, "/v1/runs/"+runID.String(), nil, nil)
	if code != http.StatusOK {
		s.t.Fatalf("read status = %d, body = %s", code, safePublicBody(body))
	}
	var status runapp.Status
	if err := json.Unmarshal(body, &status); err != nil {
		s.t.Fatalf("decode run status: %v", err)
	}
	return status
}

func (s *stack) result(runID uuid.UUID) appfinal.Summary {
	s.t.Helper()
	code, body := s.api(http.MethodGet, "/v1/runs/"+runID.String()+"/result", nil, nil)
	if code != http.StatusOK {
		s.t.Fatalf("read result = %d, body = %s", code, safePublicBody(body))
	}
	var result appfinal.Summary
	if err := json.Unmarshal(body, &result); err != nil {
		s.t.Fatalf("decode result: %v", err)
	}
	return result
}

func (s *stack) assertResultNotReady(runID uuid.UUID) {
	s.t.Helper()
	code, body := s.api(http.MethodGet, "/v1/runs/"+runID.String()+"/result", nil, nil)
	var envelope struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); code != http.StatusConflict || err != nil || envelope.Error.Code != "result_not_ready" {
		s.t.Fatalf("nonterminal result = %d %s", code, safePublicBody(body))
	}
}

func (s *stack) wait(label string, deadline time.Duration, condition func() (bool, error)) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		ok, err := condition()
		if err == nil && ok {
			return
		}
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			s.t.Logf("waiting for %s: %v", label, err)
		}
		select {
		case <-ctx.Done():
			s.t.Fatalf("timeout waiting for %s\n%s", label, s.diagnostics())
		case <-ticker.C:
		}
	}
}

type taskProbe struct {
	ID             uuid.UUID
	Status         string
	Attempts       int
	MaxAttempts    int
	LeaseToken     int64
	LeasedWorker   *string
	TerminalWorker *string
	LeaseExpiry    *time.Time
	ErrorStage     *string
	ErrorCode      *string
}

func (s *stack) task(runID uuid.UUID, kind string) (taskProbe, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var task taskProbe
	err := s.database().QueryRow(ctx, `
		SELECT id,status,attempts,max_attempts,lease_token,leased_worker,terminal_worker,
			lease_expires_at,last_error_stage,last_error_code
		FROM tasks WHERE run_id=$1 AND kind=$2
	`, runID, kind).Scan(&task.ID, &task.Status, &task.Attempts, &task.MaxAttempts, &task.LeaseToken, &task.LeasedWorker,
		&task.TerminalWorker, &task.LeaseExpiry, &task.ErrorStage, &task.ErrorCode)
	return task, err
}

type artifactCounts struct {
	Dialogues   int
	JudgeTasks  int
	Evaluations int
	Results     int
}

func (s *stack) artifacts(runID uuid.UUID) (artifactCounts, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var counts artifactCounts
	err := s.database().QueryRow(ctx, `
		SELECT (SELECT count(*) FROM dialogues WHERE run_id=$1),
			(SELECT count(*) FROM tasks WHERE run_id=$1 AND kind='judge'),
			(SELECT count(*) FROM evaluations WHERE run_id=$1),
			(SELECT count(*) FROM run_results WHERE run_id=$1)
	`, runID).Scan(&counts.Dialogues, &counts.JudgeTasks, &counts.Evaluations, &counts.Results)
	return counts, err
}

func (s *stack) forceSelectedLeaseExpired(taskID uuid.UUID) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	command, err := s.database().Exec(ctx, `
		UPDATE tasks SET lease_expires_at=clock_timestamp()-interval '1 millisecond'
		WHERE id=$1 AND status='leased'
			AND lease_started_at < clock_timestamp()-interval '2 milliseconds'
	`, taskID)
	if err != nil || command.RowsAffected() != 1 {
		s.t.Fatalf("expire selected lease: rows=%d error=%v", command.RowsAffected(), err)
	}
}

func (s *stack) databaseNow() (time.Time, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var now time.Time
	err := s.database().QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now)
	return now, err
}

func (s *stack) stop(service string) {
	s.t.Helper()
	s.mustCompose(20*time.Second, "stop", "--timeout", "8", service)
}

func (s *stack) setEnv(name, value string) {
	prefix := name + "="
	for index, entry := range s.env {
		if strings.HasPrefix(entry, prefix) {
			s.env[index] = prefix + value
			return
		}
	}
	s.env = append(s.env, prefix+value)
}

func (s *stack) kill(service string) {
	s.t.Helper()
	s.mustCompose(10*time.Second, "kill", "--signal", "KILL", service)
}

func (s *stack) serviceReady(service string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := s.compose(ctx, "exec", "-T", service, "wget", "-q", "-O", "/dev/null", "http://127.0.0.1:8081/readyz")
	return err == nil
}

func (s *stack) metrics(service string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	output, err := s.compose(ctx, "exec", "-T", service, "wget", "-q", "-O", "-", "http://127.0.0.1:8081/metrics")
	return string(output), err
}

func (s *stack) containerState(service string) (string, int) {
	s.t.Helper()
	id := strings.TrimSpace(string(s.mustCompose(5*time.Second, "ps", "--all", "--quiet", service)))
	if id == "" {
		s.t.Fatalf("missing container for %s", service)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	output, err := s.command(ctx, "docker", "inspect", "--format", "{{.State.Status}} {{.State.ExitCode}}", id)
	if err != nil {
		s.t.Fatalf("inspect %s: %v", service, err)
	}
	parts := strings.Fields(string(output))
	if len(parts) != 2 {
		s.t.Fatalf("inspect %s state: %q", service, output)
	}
	exitCode, err := strconv.Atoi(parts[1])
	if err != nil {
		s.t.Fatalf("inspect %s exit code: %v", service, err)
	}
	return parts[0], exitCode
}

func (s *stack) diagnostics() string {
	var safe strings.Builder
	for _, runID := range s.runIDs {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		var runStatus string
		var items, tasks int
		err := s.database().QueryRow(ctx, `
			SELECT status,(SELECT count(*) FROM run_items WHERE run_id=$1),
				(SELECT count(*) FROM tasks WHERE run_id=$1) FROM runs WHERE id=$1
		`, runID).Scan(&runStatus, &items, &tasks)
		cancel()
		if err == nil {
			fmt.Fprintf(&safe, "run=%s status=%s safe_items=%d safe_tasks=%d\n", runID, runStatus, items, tasks)
		}
	}
	logs := s.rawLogs()
	safe.WriteString(sanitize(logs))
	return safe.String()
}

func (s *stack) rawLogs() []byte {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	logs, _ := s.compose(ctx, "logs", "--no-color", "--tail", "80", "api", "dummybot", "worker-dialogue", "worker-judge", "worker-maintenance", "e2e-maintenance-2", "worker-all")
	return logs
}

func (s *stack) assertRawLogsExclude(canaries map[string]string) {
	s.t.Helper()
	logs := string(s.rawLogs())
	for name, canary := range canaries {
		if canary != "" && strings.Contains(logs, canary) {
			s.t.Errorf("raw process logs contain forbidden %s canary", name)
		}
	}
}

func (s *stack) cleanup() {
	if s.t.Failed() {
		s.t.Log("sanitized E2E diagnostics:\n" + s.diagnostics())
	}
	if s.pool != nil {
		s.pool.Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	output, err := s.compose(ctx, "down", "--timeout", "5", "--volumes", "--remove-orphans")
	cancel()
	if err != nil {
		s.t.Errorf("cleanup project %s: %v\n%s", s.project, err, sanitize(output))
		return
	}
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	remaining, checkErr := s.compose(ctx, "ps", "--all", "--quiet")
	cancel()
	if checkErr != nil || strings.TrimSpace(string(remaining)) != "" {
		s.t.Errorf("E2E project %s retained resources", s.project)
	}
}

func sanitize(data []byte) string {
	lines := strings.Split(string(data), "\n")
	if len(lines) > 80 {
		lines = lines[len(lines)-80:]
	}
	kept := lines[:0]
	for _, line := range lines {
		lower := strings.ToLower(line)
		if strings.Contains(lower, "postgres://") || strings.Contains(lower, "authorization") ||
			strings.Contains(lower, "transcript") || strings.Contains(lower, "validated_response") ||
			strings.Contains(lower, "provider") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}

func safePublicBody(body []byte) string {
	if len(body) > 2048 {
		body = body[:2048]
	}
	return string(body)
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
