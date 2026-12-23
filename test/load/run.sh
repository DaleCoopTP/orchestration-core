#!/usr/bin/env bash
# Runs the load test against freshly built local processes and a throwaway
# PostgreSQL container. See test/load/README.md for the settings.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
base_port=${BASE_PORT:-18080}
dialogue_workers=${DIALOGUE_WORKERS:-1}
judge_workers=${JUDGE_WORKERS:-1}
container=""
pids=()

cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  if [[ -n $container ]]; then docker rm -f "$container" >/dev/null; fi
  if [[ -n ${KEEP_LOGS:-} ]]; then mkdir -p "$KEEP_LOGS" && cp "$work"/*.log "$KEEP_LOGS"/; fi
  rm -rf "$work"
}
trap cleanup EXIT

(cd "$root" && go build -o "$work/bin/" ./cmd/...)
services=${BIN_DIR:-$work/bin}

if [[ -z ${DATABASE_URL:-} ]]; then
  image=$(sed -n 's/^ *image: \(postgres:.*\)$/\1/p' "$root/compose.yaml")
  container=$(docker run -d -e POSTGRES_PASSWORD=local-only -e POSTGRES_DB=load -p 127.0.0.1::5432 "$image" -c max_connections=500)
  port=$(docker port "$container" 5432/tcp | sed 's/.*://')
  export DATABASE_URL="postgres://postgres:local-only@127.0.0.1:$port/load?sslmode=disable"
  until docker exec "$container" pg_isready -h 127.0.0.1 -U postgres -d load >/dev/null 2>&1; do sleep 0.2; done
fi
export API_KEY=local-only-load-test-key-0123456789
"$services/migrate" up

start() { # name command...
  local name=$1
  shift
  "$@" >"$work/$name.log" 2>&1 &
  pids+=($!)
}

model=$((base_port + 2))
metrics=()
next_port=$((base_port + 10))
start_worker() { # role index
  WORKER_ID="load-$1-$2" WORKER_POLL_INTERVAL=250ms WORKER_DRAIN_TIMEOUT=5s \
    WORKER_ADMIN_LISTEN_ADDR="127.0.0.1:$next_port" \
    SIMULATOR_ADAPTER_MODE=deterministic \
    CLIENT_ADAPTER_MODE=http CLIENT_ENDPOINT="http://127.0.0.1:$model/v1/reply" \
    JUDGE_ADAPTER_MODE=http JUDGE_ENDPOINT="http://127.0.0.1:$model/v1/judge" \
    start "worker-$1-$2" "$services/worker" "--role=$1"
  metrics+=("http://127.0.0.1:$next_port/metrics")
  next_port=$((next_port + 1))
}

start model "$work/bin/dummybot" "--listen=127.0.0.1:$model" \
  "--latency-min=${LATENCY_MIN:-1s}" "--latency-max=${LATENCY_MAX:-3s}"
API_LISTEN_ADDR="127.0.0.1:$base_port" ADMIN_LISTEN_ADDR="127.0.0.1:$((base_port + 1))" \
  start api "$services/api"
for index in $(seq "$dialogue_workers"); do start_worker dialogue "$index"; done
for index in $(seq "$judge_workers"); do start_worker judge "$index"; done
start_worker maintenance 1

for url in "http://127.0.0.1:$((base_port + 1))/readyz" "${metrics[@]/%metrics/readyz}"; do
  for _ in $(seq 100); do
    curl -fs -o /dev/null "$url" && continue 2
    sleep 0.1
  done
  echo "process behind $url did not become ready" >&2
  exit 1
done

"$work/bin/loadtest" -api "http://127.0.0.1:$base_port" \
  -runs "${RUNS:-10}" -samples "${SAMPLES:-100}" -timeout "${TIMEOUT:-10m}" \
  -metrics "$(IFS=,; echo "${metrics[*]}")" ${JSON:+-json}
