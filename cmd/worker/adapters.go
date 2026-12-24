package main

import (
	"errors"
	"os"

	"github.com/DaleCoopTP/orchestration-core/internal/config"
	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/deterministic"
	inferhttp "github.com/DaleCoopTP/orchestration-core/internal/inference/http"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/replay"
	"github.com/DaleCoopTP/orchestration-core/internal/observability"
	"github.com/DaleCoopTP/orchestration-core/internal/ratelimit"
)

type inferenceAdapters interface {
	inference.Simulator
	inference.ClientBot
	inference.Judge
}

// adapterLoader builds the adapters of one worker process.
type adapterLoader struct {
	config  config.Worker
	limits  ratelimit.Store
	metrics *observability.Metrics
}

// load builds the adapter called name, which also names its shared rate limit.
func (l adapterLoader) load(name string, adapterConfig config.InferenceAdapter) (inferenceAdapters, error) {
	switch adapterConfig.Mode {
	case "deterministic":
		return deterministic.Adapters{}, nil
	case "http":
		httpConfig := inferhttp.Config{
			Endpoints: adapterConfig.Endpoints, Credential: adapterConfig.Credential,
			Timeout: l.config.InferenceTimeout, MaxWait: l.config.InferenceMaxWait,
			Observer: l.metrics.Inference(name),
		}
		if adapterConfig.RateLimit > 0 {
			limiter, err := ratelimit.New(l.limits, name, adapterConfig.RateLimit)
			if err != nil {
				return nil, errors.New("inference rate limit is invalid")
			}
			httpConfig.Limiter = limiter
		}
		adapter, err := inferhttp.New(httpConfig)
		if err != nil {
			return nil, errors.New("inference adapter configuration is invalid")
		}
		return adapter, nil
	case "replay":
		file, err := os.Open(adapterConfig.ReplayFile)
		if err != nil {
			return nil, errors.New("inference replay is unavailable")
		}
		defer file.Close()
		adapter, err := replay.Load(file)
		if err != nil {
			return nil, errors.New("inference replay is invalid")
		}
		return adapter, nil
	default:
		return nil, errors.New("inference adapter mode is unsupported")
	}
}
