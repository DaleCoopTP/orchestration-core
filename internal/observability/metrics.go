package observability

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var ErrInvalidMetrics = errors.New("invalid observability metrics")

const metricNamespace = "orchestration_core"

// durationBuckets spans instant local handlers up to multi-minute backlogs.
var durationBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2, 3, 5, 7.5, 10, 15, 20, 30, 45, 60, 90, 120, 180, 300, 600}

type Metrics struct {
	requests         *prometheus.CounterVec
	requestDuration  *prometheus.HistogramVec
	ready            *prometheus.GaugeVec
	activeHandlers   *prometheus.GaugeVec
	claims           *prometheus.CounterVec
	handlers         *prometheus.CounterVec
	heartbeats       *prometheus.CounterVec
	queueWait        *prometheus.HistogramVec
	handlerDuration  *prometheus.HistogramVec
	inferenceCalls   *prometheus.CounterVec
	limitWait        *prometheus.HistogramVec
	breakerOpen      *prometheus.GaugeVec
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
	m.queueWait = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: metricNamespace, Name: "worker_queue_wait_seconds", Help: "Time from a task becoming due to its claim.", Buckets: durationBuckets}, []string{"role", "task_kind"})
	m.handlerDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: metricNamespace, Name: "worker_handler_duration_seconds", Help: "Task handler duration, successful or not.", Buckets: durationBuckets}, []string{"role", "task_kind"})
	m.inferenceCalls = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "inference_requests_total", Help: "Requests to model endpoints by outcome."}, []string{"adapter", "outcome"})
	m.limitWait = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: metricNamespace, Name: "inference_rate_limit_wait_seconds", Help: "Time a request waited for the shared rate limit.", Buckets: durationBuckets}, []string{"adapter"})
	m.breakerOpen = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: metricNamespace, Name: "inference_breaker_open", Help: "Whether an endpoint, by its position in the configuration, is bypassed."}, []string{"adapter", "endpoint"})
	m.recoveryRuns = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "recovery_runs_total", Help: "Recovery run outcomes."}, []string{"outcome"})
	m.recoveryTasks = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "recovery_tasks_total", Help: "Recovered tasks."}, []string{"task_kind", "outcome"})
	m.finalizationRuns = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "finalization_runs_total", Help: "Finalization outcomes."}, []string{"outcome"})
	m.queueTasks = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: metricNamespace, Name: "queue_tasks", Help: "Tasks by kind and status."}, []string{"task_kind", "status"})
	m.runs = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: metricNamespace, Name: "runs", Help: "Runs by status."}, []string{"status"})
	m.samplerSamples = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: metricNamespace, Name: "sampler_samples_total", Help: "Queue sampler outcomes."}, []string{"outcome"})
	for _, collector := range []prometheus.Collector{m.requests, m.requestDuration, m.ready, m.activeHandlers, m.claims, m.handlers, m.heartbeats, m.queueWait, m.handlerDuration, m.inferenceCalls, m.limitWait, m.breakerOpen, m.recoveryRuns, m.recoveryTasks, m.finalizationRuns, m.queueTasks, m.runs, m.samplerSamples} {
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

func (m *Metrics) ObserveQueueWait(kind string, wait time.Duration) {
	if m != nil && validRole(m.process) && validKind(kind) && wait >= 0 {
		m.queueWait.WithLabelValues(m.process, kind).Observe(wait.Seconds())
	}
}

func (m *Metrics) ObserveHandlerDuration(kind string, duration time.Duration) {
	if m != nil && validRole(m.process) && validKind(kind) && duration >= 0 {
		m.handlerDuration.WithLabelValues(m.process, kind).Observe(duration.Seconds())
	}
}

// InferenceMetrics observes one adapter: simulator, client or judge.
type InferenceMetrics struct {
	metrics *Metrics
	adapter string
}

func (m *Metrics) Inference(adapter string) InferenceMetrics {
	return InferenceMetrics{metrics: m, adapter: adapter}
}

func (i InferenceMetrics) valid() bool {
	return i.metrics != nil && (i.adapter == "simulator" || i.adapter == "client" || i.adapter == "judge")
}

func (i InferenceMetrics) ObserveCall(outcome string) {
	switch outcome {
	case "success", "failed", "throttled", "timeout", "rejected", "cancelled":
		if i.valid() {
			i.metrics.inferenceCalls.WithLabelValues(i.adapter, outcome).Inc()
		}
	}
}

func (i InferenceMetrics) ObserveLimitWait(wait time.Duration) {
	if i.valid() {
		i.metrics.limitWait.WithLabelValues(i.adapter).Observe(wait.Seconds())
	}
}

func (i InferenceMetrics) SetBreakerOpen(endpoint int, open bool) {
	if !i.valid() || endpoint < 0 {
		return
	}
	value := 0.0
	if open {
		value = 1
	}
	i.metrics.breakerOpen.WithLabelValues(i.adapter, strconv.Itoa(endpoint)).Set(value)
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
