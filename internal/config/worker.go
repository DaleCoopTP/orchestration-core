package config

import (
	"errors"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/DaleCoopTP/orchestration-core/internal/worker"
)

var ErrInvalidWorkerConfiguration = errors.New("invalid worker configuration")

const (
	DefaultWorkerConcurrency = 4
	MaxWorkerConcurrency     = 1024
	DefaultInferenceTimeout  = 5 * time.Second
	DefaultInferenceMaxWait  = 30 * time.Second
	maxDatabaseConns         = 1024
	maxRateLimit             = 100_000
)

type InferenceAdapter struct {
	Mode string
	// Endpoints are interchangeable HTTP targets.
	Endpoints  []string
	ReplayFile string
	Credential string
	// RateLimit is calls per second for all workers together. Zero is unlimited.
	RateLimit float64
}

type Worker struct {
	DatabaseURL     string
	Role            worker.Role
	WorkerID        string
	PollInterval    time.Duration
	DrainTimeout    time.Duration
	AdminAddr       string
	Simulator       InferenceAdapter
	Client          InferenceAdapter
	Judge           InferenceAdapter
	LocalTestPolicy string
	// Concurrency is the number of tasks of each kind processed at once.
	Concurrency int
	// DatabaseMaxConns caps the connection pool. Zero keeps the value from
	// DATABASE_URL, or the driver default. Handlers hold no connection while they
	// wait for a model, so it can stay far below Concurrency.
	DatabaseMaxConns int
	// InferenceTimeout bounds one model call.
	InferenceTimeout time.Duration
	// InferenceMaxWait bounds how long a call waits for throttled or failing
	// endpoints before the task is released for a later retry.
	InferenceMaxWait time.Duration
	// FinalizeOnCompletion lets the worker that finishes a run's last task
	// publish the result. When false only the maintenance scanner does.
	FinalizeOnCompletion bool
}

func WorkerFromEnvironment(lookup func(string) string, roleValue string) (Worker, error) {
	if lookup == nil {
		return Worker{}, ErrInvalidWorkerConfiguration
	}
	role, err := worker.ParseRole(strings.TrimSpace(roleValue))
	if err != nil {
		return Worker{}, ErrInvalidWorkerConfiguration
	}
	poll, err := time.ParseDuration(strings.TrimSpace(lookup("WORKER_POLL_INTERVAL")))
	if err != nil {
		return Worker{}, ErrInvalidWorkerConfiguration
	}
	drain, err := time.ParseDuration(strings.TrimSpace(lookup("WORKER_DRAIN_TIMEOUT")))
	if err != nil {
		return Worker{}, ErrInvalidWorkerConfiguration
	}
	finalize, err := optionalBool(lookup("WORKER_FINALIZE_ON_COMPLETION"), true)
	if err != nil {
		return Worker{}, ErrInvalidWorkerConfiguration
	}
	concurrency, err := optionalInt(lookup("WORKER_CONCURRENCY"), DefaultWorkerConcurrency)
	if err != nil {
		return Worker{}, ErrInvalidWorkerConfiguration
	}
	databaseMaxConns, err := optionalInt(lookup("WORKER_DATABASE_MAX_CONNS"), 0)
	if err != nil {
		return Worker{}, ErrInvalidWorkerConfiguration
	}
	inferenceTimeout, err := optionalDuration(lookup("INFERENCE_TIMEOUT"), DefaultInferenceTimeout)
	if err != nil {
		return Worker{}, ErrInvalidWorkerConfiguration
	}
	credential := lookup("INFERENCE_CREDENTIAL")
	inferenceMaxWait, err := optionalDuration(lookup("INFERENCE_MAX_WAIT"), DefaultInferenceMaxWait)
	if err != nil {
		return Worker{}, ErrInvalidWorkerConfiguration
	}
	adapters := make(map[string]InferenceAdapter, 3)
	for _, prefix := range []string{"SIMULATOR", "CLIENT", "JUDGE"} {
		if adapters[prefix], err = adapterFromEnvironment(lookup, prefix, credential); err != nil {
			return Worker{}, err
		}
	}
	config := Worker{
		DatabaseURL: strings.TrimSpace(lookup("DATABASE_URL")), Role: role,
		WorkerID: strings.TrimSpace(lookup("WORKER_ID")), PollInterval: poll, DrainTimeout: drain,
		AdminAddr:            strings.TrimSpace(lookup("WORKER_ADMIN_LISTEN_ADDR")),
		Simulator:            adapters["SIMULATOR"],
		Client:               adapters["CLIENT"],
		Judge:                adapters["JUDGE"],
		LocalTestPolicy:      strings.TrimSpace(lookup("WORKER_LOCAL_TEST_POLICY")),
		FinalizeOnCompletion: finalize, Concurrency: concurrency, DatabaseMaxConns: databaseMaxConns, InferenceTimeout: inferenceTimeout, InferenceMaxWait: inferenceMaxWait,
	}
	if err := config.Validate(); err != nil {
		return Worker{}, err
	}
	return config, nil
}

func optionalBool(value string, fallback bool) (bool, error) {
	if value = strings.TrimSpace(value); value == "" {
		return fallback, nil
	}
	return strconv.ParseBool(value)
}

func optionalInt(value string, fallback int) (int, error) {
	if value = strings.TrimSpace(value); value == "" {
		return fallback, nil
	}
	return strconv.Atoi(value)
}

func optionalDuration(value string, fallback time.Duration) (time.Duration, error) {
	if value = strings.TrimSpace(value); value == "" {
		return fallback, nil
	}
	return time.ParseDuration(value)
}

func adapterFromEnvironment(lookup func(string) string, prefix, credential string) (InferenceAdapter, error) {
	var endpoints []string
	if value := strings.TrimSpace(lookup(prefix + "_ENDPOINT")); value != "" {
		for _, endpoint := range strings.Split(value, ",") {
			endpoints = append(endpoints, strings.TrimSpace(endpoint))
		}
	}
	rateLimit := 0.0
	if value := strings.TrimSpace(lookup(prefix + "_RATE_LIMIT")); value != "" {
		var err error
		if rateLimit, err = strconv.ParseFloat(value, 64); err != nil || !(rateLimit > 0) || rateLimit > maxRateLimit {
			return InferenceAdapter{}, ErrInvalidWorkerConfiguration
		}
	}
	return InferenceAdapter{
		Mode:       strings.TrimSpace(lookup(prefix + "_ADAPTER_MODE")),
		Endpoints:  endpoints,
		RateLimit:  rateLimit,
		ReplayFile: strings.TrimSpace(lookup(prefix + "_REPLAY_FILE")),
		Credential: credential,
	}, nil
}

func (c Worker) Validate() error {
	if c.DatabaseURL == "" || c.WorkerID == "" || c.WorkerID != strings.TrimSpace(c.WorkerID) ||
		len(c.WorkerID) > 256 || !utf8.ValidString(c.WorkerID) || c.PollInterval <= 0 || c.DrainTimeout <= 0 || !validWorkerListenAddress(c.AdminAddr) {
		return ErrInvalidWorkerConfiguration
	}
	if c.Concurrency < 1 || c.Concurrency > MaxWorkerConcurrency || c.DatabaseMaxConns < 0 || c.DatabaseMaxConns > maxDatabaseConns || c.InferenceTimeout <= 0 || c.InferenceMaxWait <= 0 {
		return ErrInvalidWorkerConfiguration
	}
	if _, err := worker.ParseRole(string(c.Role)); err != nil {
		return ErrInvalidWorkerConfiguration
	}
	if c.LocalTestPolicy != "" && c.LocalTestPolicy != "e2e-fast-v1" {
		return ErrInvalidWorkerConfiguration
	}
	if (c.Role == worker.RoleDialogue || c.Role == worker.RoleAll) &&
		(!validAdapter(c.Simulator) || !validAdapter(c.Client)) {
		return ErrInvalidWorkerConfiguration
	}
	if (c.Role == worker.RoleJudge || c.Role == worker.RoleAll) && !validAdapter(c.Judge) {
		return ErrInvalidWorkerConfiguration
	}
	return nil
}

func validWorkerListenAddress(address string) bool {
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	value, err := strconv.ParseUint(port, 10, 16)
	return err == nil && value > 0
}

func validAdapter(adapter InferenceAdapter) bool {
	switch adapter.Mode {
	case "deterministic":
		return len(adapter.Endpoints) == 0 && adapter.RateLimit == 0 && adapter.ReplayFile == ""
	case "http":
		return validEndpoints(adapter.Endpoints) && adapter.ReplayFile == ""
	case "replay":
		return len(adapter.Endpoints) == 0 && adapter.RateLimit == 0 && adapter.ReplayFile != ""
	default:
		return false
	}
}

func validEndpoints(endpoints []string) bool {
	return len(endpoints) > 0 && !slices.Contains(endpoints, "")
}
