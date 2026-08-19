//go:build compose

package compose_test

import (
	"context"
	"encoding/json"
	"os/exec"
	"strings"
	"testing"
	"time"
)

type composeConfig struct {
	Services map[string]service `json:"services"`
}

type service struct {
	Image       string                    `json:"image"`
	Build       build                     `json:"build"`
	Command     []string                  `json:"command"`
	Environment map[string]string         `json:"environment"`
	Healthcheck *healthcheck              `json:"healthcheck"`
	DependsOn   map[string]map[string]any `json:"depends_on"`
	Ports       []port                    `json:"ports"`
}

type build struct {
	Target string `json:"target"`
}
type healthcheck struct {
	Test []string `json:"test"`
}
type port struct {
	HostIP string `json:"host_ip"`
}

func TestProductionRolesAreIsolatedInResolvedCompose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "docker", "compose", "config", "--format", "json").Output()
	if err != nil {
		t.Fatalf("docker compose config: %v", err)
	}
	var config composeConfig
	if err := json.Unmarshal(output, &config); err != nil {
		t.Fatalf("decode compose config: %v", err)
	}

	wantServices := []string{"postgres", "migrate", "api", "dummybot", "worker-dialogue", "worker-judge", "worker-maintenance"}
	for _, name := range wantServices {
		if _, ok := config.Services[name]; !ok {
			t.Errorf("service %q is missing", name)
		}
	}
	if len(config.Services) != len(wantServices) {
		t.Fatalf("services = %d, want %d", len(config.Services), len(wantServices))
	}

	roles := map[string]string{"worker-dialogue": "dialogue", "worker-judge": "judge", "worker-maintenance": "maintenance"}
	workerImage := ""
	for name, role := range roles {
		current := config.Services[name]
		if workerImage == "" {
			workerImage = current.Image
		}
		if current.Image != workerImage {
			t.Errorf("%s image/target = %q/%q", name, current.Image, current.Build.Target)
		}
		if len(current.Command) != 1 || current.Command[0] != "--role="+role {
			t.Errorf("%s command = %v", name, current.Command)
		}
		if current.Healthcheck == nil || !contains(current.Healthcheck.Test, "/readyz") {
			t.Errorf("%s has no readiness healthcheck", name)
		}
		if len(current.Ports) != 0 {
			t.Errorf("%s publishes admin ports", name)
		}
		if _, ok := current.DependsOn["migrate"]; !ok {
			t.Errorf("%s does not depend on migration", name)
		}
		for _, value := range current.Command {
			if strings.Contains(value, "--role=all") {
				t.Errorf("%s uses all role", name)
			}
		}
	}
	if config.Services["worker-dialogue"].Build.Target != "worker" {
		t.Error("worker image does not have a single build owner")
	}
	if config.Services["worker-judge"].Build.Target != "" || config.Services["worker-maintenance"].Build.Target != "" {
		t.Error("worker image has multiple build owners")
	}

	dialogue := config.Services["worker-dialogue"].Environment
	if dialogue["SIMULATOR_ADAPTER_MODE"] == "" || dialogue["CLIENT_ADAPTER_MODE"] == "" || dialogue["JUDGE_ADAPTER_MODE"] != "" {
		t.Errorf("dialogue adapters = %v", dialogue)
	}
	judge := config.Services["worker-judge"].Environment
	if judge["JUDGE_ADAPTER_MODE"] == "" || judge["SIMULATOR_ADAPTER_MODE"] != "" || judge["CLIENT_ADAPTER_MODE"] != "" {
		t.Errorf("judge adapters = %v", judge)
	}
	maintenance := config.Services["worker-maintenance"].Environment
	for key := range maintenance {
		if strings.Contains(key, "ADAPTER") || strings.Contains(key, "ENDPOINT") || strings.Contains(key, "CREDENTIAL") {
			t.Errorf("maintenance receives inference setting %q", key)
		}
	}

	if config.Services["migrate"].Build.Target != "migrate" || len(config.Services["migrate"].Command) != 1 || config.Services["migrate"].Command[0] != "up" {
		t.Error("migration service does not run current migration")
	}
	if config.Services["api"].Healthcheck == nil || !contains(config.Services["api"].Healthcheck.Test, "/readyz") {
		t.Error("API has no readiness healthcheck")
	}
	if len(config.Services["api"].Ports) != 2 {
		t.Errorf("API ports = %v", config.Services["api"].Ports)
	}
	for _, port := range config.Services["api"].Ports {
		if port.HostIP != "127.0.0.1" {
			t.Errorf("API port is published on %q, want loopback", port.HostIP)
		}
	}
	if !strings.Contains(config.Services["postgres"].Image, "@sha256:") {
		t.Errorf("PostgreSQL image is not digest-pinned: %q", config.Services["postgres"].Image)
	}
	if config.Services["dummybot"].Healthcheck == nil || !contains(config.Services["dummybot"].Healthcheck.Test, "/healthz") {
		t.Error("dummybot has no healthcheck")
	}
}

func contains(values []string, suffix string) bool {
	for _, value := range values {
		if strings.Contains(value, suffix) {
			return true
		}
	}
	return false
}
