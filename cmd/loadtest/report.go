package main

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"slices"
	"sort"
	"text/tabwriter"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

const queueWaitMetric = "orchestration_core_worker_queue_wait_seconds"

// percentiles are seconds.
type percentiles struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
}

type report struct {
	Runs              int                    `json:"runs"`
	RunsFailed        int                    `json:"runs_failed"`
	Dialogues         int                    `json:"dialogues"`
	DialoguesFailed   int                    `json:"dialogues_failed"`
	TasksRetried      int                    `json:"tasks_retried"`
	WallSeconds       float64                `json:"wall_seconds"`
	DialoguesPerSec   float64                `json:"dialogues_per_second"`
	DialogueLatency   percentiles            `json:"dialogue_latency"`
	RunLatency        percentiles            `json:"run_latency"`
	FinalizationDelay percentiles            `json:"finalization_delay"`
	CreatesRejected   int64                  `json:"creates_rejected"`
	ProbeSeconds      float64                `json:"probe_seconds,omitempty"`
	QueueWait         map[string]percentiles `json:"queue_wait,omitempty"`
}

func waitTerminal(ctx context.Context, pool *pgxpool.Pool, runIDs []uuid.UUID) error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		var open int
		if err := pool.QueryRow(ctx, `
			SELECT count(*) FROM runs WHERE id = ANY($1) AND status NOT IN ('completed', 'failed')
		`, runIDs).Scan(&open); err != nil {
			return fmt.Errorf("wait for runs: %w", err)
		}
		if open == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%d runs unfinished: %w", open, ctx.Err())
		case <-ticker.C:
		}
	}
}

func measure(ctx context.Context, pool *pgxpool.Pool, runIDs []uuid.UUID) (report, error) {
	result := report{}
	err := pool.QueryRow(ctx, `
		WITH work AS (
			SELECT run_id, max(terminal_at) AS last_terminal FROM tasks WHERE run_id = ANY($1) GROUP BY run_id
		), timing AS (
			SELECT run.status, run.created_at, run.completed_at,
				extract(epoch FROM run.completed_at - run.created_at)::float8 AS latency,
				extract(epoch FROM run.completed_at - work.last_terminal)::float8 AS delay
			FROM runs run JOIN work ON work.run_id = run.id
		)
		SELECT count(*), count(*) FILTER (WHERE status = 'failed'),
			extract(epoch FROM max(completed_at) - min(created_at))::float8,
			percentile_cont(0.50) WITHIN GROUP (ORDER BY latency),
			percentile_cont(0.95) WITHIN GROUP (ORDER BY latency),
			percentile_cont(0.99) WITHIN GROUP (ORDER BY latency),
			percentile_cont(0.50) WITHIN GROUP (ORDER BY delay),
			percentile_cont(0.95) WITHIN GROUP (ORDER BY delay),
			percentile_cont(0.99) WITHIN GROUP (ORDER BY delay)
		FROM timing
	`, runIDs).Scan(&result.Runs, &result.RunsFailed, &result.WallSeconds,
		&result.RunLatency.P50, &result.RunLatency.P95, &result.RunLatency.P99,
		&result.FinalizationDelay.P50, &result.FinalizationDelay.P95, &result.FinalizationDelay.P99)
	if err != nil {
		return report{}, fmt.Errorf("measure runs: %w", err)
	}
	var workSeconds float64
	err = pool.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE status = 'failed'),
			extract(epoch FROM max(completed_at) - min(created_at))::float8,
			percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at)::float8),
			percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at)::float8),
			percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at)::float8),
			(SELECT count(*) FROM tasks WHERE run_id = ANY($1) AND attempts > 1)
		FROM run_items WHERE run_id = ANY($1)
	`, runIDs).Scan(&result.Dialogues, &result.DialoguesFailed, &workSeconds,
		&result.DialogueLatency.P50, &result.DialogueLatency.P95, &result.DialogueLatency.P99, &result.TasksRetried)
	if err != nil {
		return report{}, fmt.Errorf("measure dialogues: %w", err)
	}
	if workSeconds > 0 {
		result.DialoguesPerSec = float64(result.Dialogues-result.DialoguesFailed) / workSeconds
	}
	return result, nil
}

// scrapeQueueWait merges the queue wait histograms of every worker. The numbers
// cover the workers' lifetime, so start them fresh for each measurement.
func scrapeQueueWait(ctx context.Context, targets []string) (map[string]percentiles, error) {
	merged := map[string]map[float64]uint64{}
	for _, target := range targets {
		families, err := scrape(ctx, target)
		if err != nil {
			return nil, fmt.Errorf("scrape worker metrics: %w", err)
		}
		family, found := families[queueWaitMetric]
		if !found {
			continue
		}
		for _, metric := range family.GetMetric() {
			kind := ""
			for _, label := range metric.GetLabel() {
				if label.GetName() == "task_kind" {
					kind = label.GetValue()
				}
			}
			if merged[kind] == nil {
				merged[kind] = map[float64]uint64{}
			}
			for _, bucket := range metric.GetHistogram().GetBucket() {
				merged[kind][bucket.GetUpperBound()] += bucket.GetCumulativeCount()
			}
		}
	}
	result := map[string]percentiles{}
	for kind, buckets := range merged {
		result[kind] = percentiles{P50: quantile(.50, buckets), P95: quantile(.95, buckets), P99: quantile(.99, buckets)}
	}
	return result, nil
}

func scrape(ctx context.Context, target string) (map[string]*dto.MetricFamily, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", response.StatusCode)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	return parser.TextToMetricFamilies(response.Body)
}

// quantile interpolates inside cumulative histogram buckets, like the
// Prometheus histogram_quantile function.
func quantile(q float64, cumulative map[float64]uint64) float64 {
	bounds := slices.Collect(maps.Keys(cumulative))
	sort.Float64s(bounds)
	if len(bounds) == 0 || cumulative[bounds[len(bounds)-1]] == 0 {
		return 0
	}
	rank := q * float64(cumulative[bounds[len(bounds)-1]])
	lowerBound, lowerCount := 0.0, 0.0
	for _, bound := range bounds {
		count := float64(cumulative[bound])
		if count >= rank {
			if math.IsInf(bound, 1) || count == lowerCount {
				return lowerBound
			}
			return lowerBound + (bound-lowerBound)*(rank-lowerCount)/(count-lowerCount)
		}
		lowerBound, lowerCount = bound, count
	}
	return lowerBound
}

func (r report) print(out io.Writer) error {
	table := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintf(table, "runs\t%d (%d failed)\n", r.Runs, r.RunsFailed)
	fmt.Fprintf(table, "dialogues\t%d (%d failed, %d tasks retried)\n", r.Dialogues, r.DialoguesFailed, r.TasksRetried)
	fmt.Fprintf(table, "wall time\t%.1f s\n", r.WallSeconds)
	if r.CreatesRejected > 0 {
		fmt.Fprintf(table, "creates rejected\t%d, each retried\n", r.CreatesRejected)
	}
	if r.ProbeSeconds > 0 {
		fmt.Fprintf(table, "small late run\t%.1f s\n", r.ProbeSeconds)
	}
	fmt.Fprintf(table, "throughput\t%.1f dialogues/s\n\n", r.DialoguesPerSec)
	fmt.Fprintln(table, "seconds\tp50\tp95\tp99")
	row := func(name string, p percentiles) {
		fmt.Fprintf(table, "%s\t%.2f\t%.2f\t%.2f\n", name, p.P50, p.P95, p.P99)
	}
	row("dialogue, created to scored", r.DialogueLatency)
	row("run, created to completed", r.RunLatency)
	row("run completion after last task", r.FinalizationDelay)
	for _, kind := range slices.Sorted(maps.Keys(r.QueueWait)) {
		row(kind+" queue wait", r.QueueWait[kind])
	}
	return table.Flush()
}
