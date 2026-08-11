package observability

import (
	"errors"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

var ErrInvalidMetrics = errors.New("invalid observability metrics")

const metricNamespace = "orchestration_core"

type Metrics struct {
	requests         *prometheus.CounterVec
	requestDuration  *prometheus.HistogramVec
	ready            *prometheus.GaugeVec
	activeHandlers   *prometheus.GaugeVec
	claims           *prometheus.CounterVec
	handlers         *prometheus.CounterVec
	heartbeats       *prometheus.CounterVec
	recoveryRuns     *prometheus.CounterVec
	recoveryTasks    *prometheus.CounterVec
	finalizationRuns *prometheus.CounterVec
	queueTasks       *prometheus.GaugeVec
	runs             *prometheus.GaugeVec
	samplerSamples   *prometheus.CounterVec
	process          string
}

func NewMetrics(registry prometheus.Registerer, process string) (*Metrics, error) {
	if registry == nil || !validProcess(process) {
		return nil, ErrInvalidMetrics
	}
	m := &Metrics{process: process}
	m.requests = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "http_requests_total", Help: "Operator and admin HTTP requests."}, []string{"process", "route", "method", "status_class"})
	m.requestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: metricNamespace, Name: "http_request_duration_seconds", Help: "Operator and admin HTTP request duration."}, []string{"process", "route"})
	m.ready = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: metricNamespace, Name: "process_ready", Help: "Whether a process is ready."}, []string{"process", "role"})
	m.activeHandlers = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: metricNamespace, Name: "worker_active_handlers", Help: "Active worker handlers."}, []string{"role", "task_kind"})
	m.claims = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "worker_claims_total", Help: "Worker task claims."}, []string{"role", "task_kind", "outcome"})
	m.handlers = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "worker_handler_total", Help: "Worker handler outcomes."}, []string{"role", "task_kind", "outcome"})
	m.heartbeats = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "worker_heartbeat_total", Help: "Worker heartbeat outcomes."}, []string{"role", "task_kind", "outcome"})
	m.recoveryRuns = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "recovery_runs_total", Help: "Recovery run outcomes."}, []string{"outcome"})
	m.recoveryTasks = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "recovery_tasks_total", Help: "Recovered tasks."}, []string{"task_kind", "outcome"})
	m.finalizationRuns = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "finalization_runs_total", Help: "Finalization outcomes."}, []string{"outcome"})
	m.queueTasks = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: metricNamespace, Name: "queue_tasks", Help: "Tasks by kind and status."}, []string{"task_kind", "status"})
	m.runs = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: metricNamespace, Name: "runs", Help: "Runs by status."}, []string{"status"})
	m.samplerSamples = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "sampler_samples_total", Help: "Queue sampler outcomes."}, []string{"outcome"})
	for _, collector := range []prometheus.Collector{m.requests, m.requestDuration, m.ready, m.activeHandlers, m.claims, m.handlers, m.heartbeats, m.recoveryRuns, m.recoveryTasks, m.finalizationRuns, m.queueTasks, m.runs, m.samplerSamples} {
		if err := registry.Register(collector); err != nil {
			return nil, fmt.Errorf("register metrics: %w", err)
		}
	}
	return m, nil
}

func (m *Metrics) SetReady(role string, ready bool) {
	if m == nil || !validRole(role) {
		return
	}
	value := 0.0
	if ready {
		value = 1
	}
	m.ready.WithLabelValues(m.process, role).Set(value)
}

func (m *Metrics) ObserveHTTP(route, method, statusClass string, seconds float64) {
	if m == nil || !validRoute(route) || !validMethod(method) || !validStatusClass(statusClass) {
		return
	}
	m.requests.WithLabelValues(m.process, route, method, statusClass).Inc()
	m.requestDuration.WithLabelValues(m.process, route).Observe(seconds)
}

func (m *Metrics) SetQueueTasks(kind, status string, count int) {
	if m == nil || !validKind(kind) || !validTaskStatus(status) || count < 0 {
		return
	}
	m.queueTasks.WithLabelValues(kind, status).Set(float64(count))
}

func (m *Metrics) SetRuns(status string, count int) {
	if m == nil || !validRunStatus(status) || count < 0 {
		return
	}
	m.runs.WithLabelValues(status).Set(float64(count))
}

func (m *Metrics) ObserveSampler(outcome string) {
	if m != nil && validOutcome(outcome) {
		m.samplerSamples.WithLabelValues(outcome).Inc()
	}
}

func (m *Metrics) SetActiveHandlers(kind string, count int) {
	if m == nil || !validRole(m.process) || !validKind(kind) || count < 0 {
		return
	}
	m.activeHandlers.WithLabelValues(m.process, kind).Set(float64(count))
}

func (m *Metrics) ObserveClaim(kind, outcome string) {
	if m != nil && validRole(m.process) && validKind(kind) && validOutcome(outcome) {
		m.claims.WithLabelValues(m.process, kind, outcome).Inc()
	}
}

func (m *Metrics) ObserveHandler(kind, outcome string) {
	if m != nil && validRole(m.process) && validKind(kind) && validOutcome(outcome) {
		m.handlers.WithLabelValues(m.process, kind, outcome).Inc()
	}
}

func (m *Metrics) ObserveHeartbeat(kind, outcome string) {
	if m != nil && validRole(m.process) && validKind(kind) && validOutcome(outcome) {
		m.heartbeats.WithLabelValues(m.process, kind, outcome).Inc()
	}
}

func validProcess(value string) bool { return value == "api" || validRole(value) }
func validRole(value string) bool {
	return value == "dialogue" || value == "judge" || value == "maintenance" || value == "all" || value == "api"
}
func validRoute(value string) bool {
	return value == "create_run" || value == "get_run" || value == "get_result" || value == "health" || value == "ready" || value == "metrics" || value == "unknown"
}
func validMethod(value string) bool { return value == "GET" || value == "POST" || value == "OTHER" }
func validStatusClass(value string) bool {
	return value == "1xx" || value == "2xx" || value == "3xx" || value == "4xx" || value == "5xx"
}
func validKind(value string) bool { return value == "dialogue" || value == "judge" }
func validTaskStatus(value string) bool {
	return value == "pending" || value == "leased" || value == "done" || value == "failed" || value == "dead_letter"
}
func validRunStatus(value string) bool {
	return value == "running" || value == "aggregating" || value == "completed" || value == "failed"
}
func validOutcome(value string) bool {
	return value == "success" || value == "failed" || value == "empty" || value == "claimed" || value == "not_claimed" || value == "applied" || value == "already_applied" || value == "requeued" || value == "dead_letter" || value == "lease_lost"
}
