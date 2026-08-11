package observability

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

var ErrInvalidSampler = errors.New("invalid queue sampler")

type TaskCount struct {
	Kind, Status string
	Count        int
}
type RunCount struct {
	Status string
	Count  int
}
type Snapshot struct {
	Tasks []TaskCount
	Runs  []RunCount
}

type SnapshotReader interface {
	Sample(context.Context) (Snapshot, error)
}
type Ticker interface {
	C() <-chan time.Time
	Stop()
}
type TickerFactory interface{ NewTicker(time.Duration) Ticker }

type Sampler struct {
	reader            SnapshotReader
	metrics           *Metrics
	logger            Logger
	interval, timeout time.Duration
	tickers           TickerFactory
	mu                sync.Mutex
	previousTasks     map[string]TaskCount
	previousRuns      map[string]RunCount
}

func NewSampler(reader SnapshotReader, metrics *Metrics, logger Logger, interval, timeout time.Duration, tickers TickerFactory) (*Sampler, error) {
	if reader == nil || metrics == nil || interval <= 0 || timeout <= 0 || tickers == nil {
		return nil, ErrInvalidSampler
	}
	return &Sampler{reader: reader, metrics: metrics, logger: logger, interval: interval, timeout: timeout, tickers: tickers, previousTasks: map[string]TaskCount{}, previousRuns: map[string]RunCount{}}, nil
}

func (s *Sampler) Run(ctx context.Context) error {
	ticker := s.tickers.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
			s.sample(ctx)
		}
	}
}

func (s *Sampler) sample(ctx context.Context) {
	iteration, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	snapshot, err := s.reader.Sample(iteration)
	if err != nil {
		s.metrics.ObserveSampler("failed")
		s.logger.Operation(ctx, slog.LevelWarn, "queue_sampler", "failed", "", "", "database_unavailable")
		return
	}
	s.metrics.ObserveSampler("success")
	s.mu.Lock()
	defer s.mu.Unlock()
	currentTasks := make(map[string]TaskCount, len(snapshot.Tasks))
	for _, count := range snapshot.Tasks {
		if !validKind(count.Kind) || !validTaskStatus(count.Status) || count.Count < 0 {
			continue
		}
		key := count.Kind + "\x00" + count.Status
		currentTasks[key] = count
		s.metrics.SetQueueTasks(count.Kind, count.Status, count.Count)
	}
	for key, previous := range s.previousTasks {
		if _, present := currentTasks[key]; !present {
			s.metrics.SetQueueTasks(previous.Kind, previous.Status, 0)
		}
	}
	currentRuns := make(map[string]RunCount, len(snapshot.Runs))
	for _, count := range snapshot.Runs {
		if !validRunStatus(count.Status) || count.Count < 0 {
			continue
		}
		currentRuns[count.Status] = count
		s.metrics.SetRuns(count.Status, count.Count)
	}
	for key, previous := range s.previousRuns {
		if _, present := currentRuns[key]; !present {
			s.metrics.SetRuns(previous.Status, 0)
		}
	}
	s.previousTasks, s.previousRuns = currentTasks, currentRuns
}

type SystemTickerFactory struct{}
type systemTicker struct{ ticker *time.Ticker }

func (SystemTickerFactory) NewTicker(interval time.Duration) Ticker {
	return systemTicker{ticker: time.NewTicker(interval)}
}
func (t systemTicker) C() <-chan time.Time { return t.ticker.C }
func (t systemTicker) Stop()               { t.ticker.Stop() }
