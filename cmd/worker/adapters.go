package main

import (
	"errors"
	"os"
	"time"

	"github.com/DaleCoopTP/orchestration-core/internal/config"
	"github.com/DaleCoopTP/orchestration-core/internal/inference"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/deterministic"
	inferhttp "github.com/DaleCoopTP/orchestration-core/internal/inference/http"
	"github.com/DaleCoopTP/orchestration-core/internal/inference/replay"
)

type inferenceAdapters interface {
	inference.Simulator
	inference.ClientBot
	inference.Judge
}

func loadAdapters(adapterConfig config.InferenceAdapter, timeout time.Duration) (inferenceAdapters, error) {
	switch adapterConfig.Mode {
	case "deterministic":
		return deterministic.Adapters{}, nil
	case "http":
		adapter, err := inferhttp.New(inferhttp.Config{Endpoint: adapterConfig.Endpoint, Credential: adapterConfig.Credential, Timeout: timeout})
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
