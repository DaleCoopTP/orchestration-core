package config

import (
	"errors"
	"testing"
)

func TestWorkerConfigurationIsRoleAwareAndExplicit(t *testing.T) {
	values := map[string]string{
		"DATABASE_URL": "postgres://example.invalid/orchestration", "WORKER_ID": "worker-1",
		"WORKER_POLL_INTERVAL": "250ms", "WORKER_DRAIN_TIMEOUT": "10s",
		"WORKER_ADMIN_LISTEN_ADDR": "127.0.0.1:8082",
		"SIMULATOR_ADAPTER_MODE":   "deterministic", "CLIENT_ADAPTER_MODE": "deterministic",
		"JUDGE_ADAPTER_MODE": "deterministic",
	}
	lookup := func(name string) string { return values[name] }
	for _, role := range []string{"dialogue", "judge", "maintenance", "all"} {
		if _, err := WorkerFromEnvironment(lookup, role); err != nil {
			t.Fatalf("WorkerFromEnvironment(%s): %v", role, err)
		}
	}
	for _, role := range []string{"", "unknown"} {
		if _, err := WorkerFromEnvironment(lookup, role); !errors.Is(err, ErrInvalidWorkerConfiguration) {
			t.Fatalf("role %q error = %v", role, err)
		}
	}
	delete(values, "JUDGE_ADAPTER_MODE")
	if _, err := WorkerFromEnvironment(lookup, "judge"); !errors.Is(err, ErrInvalidWorkerConfiguration) {
		t.Fatalf("missing judge adapter error = %v", err)
	}
	if _, err := WorkerFromEnvironment(lookup, "maintenance"); err != nil {
		t.Fatalf("maintenance unexpectedly requires adapter: %v", err)
	}
	values["JUDGE_ADAPTER_MODE"] = "deterministic"
	defaults, err := WorkerFromEnvironment(lookup, "judge")
	if err != nil || defaults.Concurrency != DefaultWorkerConcurrency || defaults.DatabaseMaxConns != 0 ||
		defaults.InferenceTimeout != DefaultInferenceTimeout || !defaults.FinalizeOnCompletion {
		t.Fatalf("defaults = %+v, %v", defaults, err)
	}
	for name, invalid := range map[string][]string{
		"WORKER_CONCURRENCY":            {"0", "-1", "1025", "many"},
		"WORKER_DATABASE_MAX_CONNS":     {"-1", "1025", "x"},
		"INFERENCE_TIMEOUT":             {"0s", "-1s", "5"},
		"WORKER_FINALIZE_ON_COMPLETION": {"maybe"},
	} {
		for _, value := range invalid {
			values[name] = value
			if _, err := WorkerFromEnvironment(lookup, "judge"); !errors.Is(err, ErrInvalidWorkerConfiguration) {
				t.Fatalf("%s=%q error = %v", name, value, err)
			}
		}
		delete(values, name)
	}
	values["JUDGE_ADAPTER_MODE"] = "http"
	values["JUDGE_ENDPOINT"], values["JUDGE_RATE_LIMIT"] = "http://a.example/judge, http://b.example/judge", "12.5"
	if judge, err := WorkerFromEnvironment(lookup, "judge"); err != nil || len(judge.Judge.Endpoints) != 2 ||
		judge.Judge.Endpoints[1] != "http://b.example/judge" || judge.Judge.RateLimit != 12.5 {
		t.Fatalf("judge adapter = %+v, %v", judge.Judge, err)
	}
	for _, rate := range []string{"0", "-1", "NaN", "Inf", "fast"} {
		values["JUDGE_RATE_LIMIT"] = rate
		if _, err := WorkerFromEnvironment(lookup, "judge"); !errors.Is(err, ErrInvalidWorkerConfiguration) {
			t.Fatalf("rate limit %q error = %v", rate, err)
		}
	}
	values["JUDGE_RATE_LIMIT"], values["JUDGE_ENDPOINT"] = "", "http://a.example/judge,"
	if _, err := WorkerFromEnvironment(lookup, "judge"); !errors.Is(err, ErrInvalidWorkerConfiguration) {
		t.Fatalf("empty endpoint error = %v", err)
	}
	values["JUDGE_ADAPTER_MODE"], values["JUDGE_ENDPOINT"] = "deterministic", ""
	values["WORKER_CONCURRENCY"], values["WORKER_DATABASE_MAX_CONNS"] = "200", "16"
	if tuned, err := WorkerFromEnvironment(lookup, "judge"); err != nil || tuned.Concurrency != 200 || tuned.DatabaseMaxConns != 16 {
		t.Fatalf("tuned = %+v, %v", tuned, err)
	}
	delete(values, "WORKER_ADMIN_LISTEN_ADDR")
	if _, err := WorkerFromEnvironment(lookup, "maintenance"); !errors.Is(err, ErrInvalidWorkerConfiguration) {
		t.Fatalf("missing worker admin address error = %v", err)
	}
	values["WORKER_ADMIN_LISTEN_ADDR"] = "127.0.0.1:8082"
	values["WORKER_LOCAL_TEST_POLICY"] = "unknown"
	if _, err := WorkerFromEnvironment(lookup, "maintenance"); !errors.Is(err, ErrInvalidWorkerConfiguration) {
		t.Fatalf("unknown local test policy error = %v", err)
	}
	values["WORKER_LOCAL_TEST_POLICY"] = "e2e-fast-v1"
	if got, err := WorkerFromEnvironment(lookup, "maintenance"); err != nil || got.LocalTestPolicy != "e2e-fast-v1" {
		t.Fatalf("explicit local test policy = %q/%v", got.LocalTestPolicy, err)
	}
}
