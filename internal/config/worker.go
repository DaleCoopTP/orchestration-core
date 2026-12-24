package config

import (
	"errors"
	"net"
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
	maxDatabaseConns         = 1024
)

type InferenceAdapter struct {
	Mode       string
	Endpoint   string
	ReplayFile string
	Credential string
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
	config := Worker{
		DatabaseURL: strings.TrimSpace(lookup("DATABASE_URL")), Role: role,
		WorkerID: strings.TrimSpace(lookup("WORKER_ID")), PollInterval: poll, DrainTimeout: drain,
		AdminAddr:            strings.TrimSpace(lookup("WORKER_ADMIN_LISTEN_ADDR")),
		Simulator:            adapterFromEnvironment(lookup, "SIMULATOR", credential),
		Client:               adapterFromEnvironment(lookup, "CLIENT", credential),
		Judge:                adapterFromEnvironment(lookup, "JUDGE", credential),
		LocalTestPolicy:      strings.TrimSpace(lookup("WORKER_LOCAL_TEST_POLICY")),
		FinalizeOnCompletion: finalize, Concurrency: concurrency, DatabaseMaxConns: databaseMaxConns, InferenceTimeout: inferenceTimeout,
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

func adapterFromEnvironment(lookup func(string) string, prefix, credential string) InferenceAdapter {
	return InferenceAdapter{
		Mode:       strings.TrimSpace(lookup(prefix + "_ADAPTER_MODE")),
		Endpoint:   strings.TrimSpace(lookup(prefix + "_ENDPOINT")),
		ReplayFile: strings.TrimSpace(lookup(prefix + "_REPLAY_FILE")),
		Credential: credential,
	}
}

func (c Worker) Validate() error {
	if c.DatabaseURL == "" || c.WorkerID == "" || c.WorkerID != strings.TrimSpace(c.WorkerID) ||
		len(c.WorkerID) > 256 || !utf8.ValidString(c.WorkerID) || c.PollInterval <= 0 || c.DrainTimeout <= 0 || !validWorkerListenAddress(c.AdminAddr) {
		return ErrInvalidWorkerConfiguration
	}
	if c.Concurrency < 1 || c.Concurrency > MaxWorkerConcurrency || c.DatabaseMaxConns < 0 || c.DatabaseMaxConns > maxDatabaseConns || c.InferenceTimeout <= 0 {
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
		return adapter.Endpoint == "" && adapter.ReplayFile == ""
	case "http":
		return adapter.Endpoint != "" && adapter.ReplayFile == ""
	case "replay":
		return adapter.Endpoint == "" && adapter.ReplayFile != ""
	default:
		return false
	}
}
