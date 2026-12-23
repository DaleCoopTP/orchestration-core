package recovery

import (
	"errors"
	"math/rand/v2"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/queue"
)

var ErrInvalidPolicy = errors.New("invalid recovery policy")

type Policy struct {
	TaskLease         time.Duration
	HeartbeatInterval time.Duration
	HeartbeatJitter   float64
	HeartbeatTimeout  time.Duration
	SafetyMargin      time.Duration
	ReaperInterval    time.Duration
	ReclaimGrace      time.Duration
	ReaperBatch       int
	MaxAttempts       int
	DialogueRetryBase time.Duration
	JudgeRetryBase    time.Duration
	RetryCap          time.Duration
	PoolSize          int
}

func DefaultPolicy() Policy {
	return Policy{
		TaskLease:         120 * time.Second,
		HeartbeatInterval: 30 * time.Second,
		HeartbeatJitter:   0.10,
		HeartbeatTimeout:  5 * time.Second,
		SafetyMargin:      15 * time.Second,
		ReaperInterval:    15 * time.Second,
		ReclaimGrace:      10 * time.Second,
		ReaperBatch:       32,
		MaxAttempts:       queue.DefaultMaxAttempts,
		DialogueRetryBase: 5 * time.Second,
		JudgeRetryBase:    2 * time.Second,
		RetryCap:          5 * time.Minute,
		PoolSize:          4,
	}
}

func (p Policy) Validate() error {
	if p.TaskLease <= 0 || p.HeartbeatInterval <= 0 || p.HeartbeatJitter < 0 || p.HeartbeatJitter > 0.10 ||
		p.HeartbeatTimeout <= 0 || p.HeartbeatTimeout >= p.HeartbeatInterval || p.SafetyMargin <= 0 ||
		p.TaskLease <= p.HeartbeatInterval+time.Duration(float64(p.HeartbeatInterval)*p.HeartbeatJitter)+p.SafetyMargin ||
		p.ReaperInterval <= 0 || p.ReclaimGrace < 0 || p.ReaperBatch < 1 || p.ReaperBatch > 32 ||
		p.MaxAttempts < 1 || p.DialogueRetryBase <= 0 || p.JudgeRetryBase <= 0 || p.RetryCap <= 0 ||
		p.DialogueRetryBase > p.RetryCap || p.JudgeRetryBase > p.RetryCap || p.PoolSize < 1 {
		return ErrInvalidPolicy
	}
	return nil
}

type JitterSource interface {
	Apply(time.Duration, float64) time.Duration
}

// UniformJitter spreads a delay evenly over value ± fraction so that workers
// started together, or tasks failed by one outage, do not act in lockstep.
type UniformJitter struct{}

func (UniformJitter) Apply(value time.Duration, fraction float64) time.Duration {
	return time.Duration(float64(value) * (1 + fraction*(2*rand.Float64()-1)))
}

// NoJitter keeps delays exact for tests.
type NoJitter struct{}

func (NoJitter) Apply(value time.Duration, _ float64) time.Duration { return value }

func (p Policy) RetryDelay(kind queue.Kind, attempt int, jitter JitterSource) (time.Duration, error) {
	if err := p.Validate(); err != nil || !kind.Valid() || attempt < 1 || jitter == nil {
		return 0, ErrInvalidPolicy
	}
	base := p.DialogueRetryBase
	if kind == queue.Judge {
		base = p.JudgeRetryBase
	}
	delay := base
	for current := 1; current < attempt && delay < p.RetryCap; current++ {
		if delay > p.RetryCap/2 {
			delay = p.RetryCap
			break
		}
		delay *= 2
	}
	if delay > p.RetryCap {
		delay = p.RetryCap
	}
	delay = jitter.Apply(delay, p.HeartbeatJitter)
	if delay < 0 {
		return 0, ErrInvalidPolicy
	}
	if delay > p.RetryCap {
		delay = p.RetryCap
	}
	return delay, nil
}

func (p Policy) HeartbeatDelay(jitter JitterSource) (time.Duration, error) {
	if err := p.Validate(); err != nil || jitter == nil {
		return 0, ErrInvalidPolicy
	}
	delay := jitter.Apply(p.HeartbeatInterval, p.HeartbeatJitter)
	minimum := time.Duration(float64(p.HeartbeatInterval) * (1 - p.HeartbeatJitter))
	maximum := time.Duration(float64(p.HeartbeatInterval) * (1 + p.HeartbeatJitter))
	if delay < minimum || delay > maximum {
		return 0, ErrInvalidPolicy
	}
	return delay, nil
}
