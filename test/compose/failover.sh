#!/usr/bin/env bash
# Kills one of three API replicas during traffic. Every create must still
# succeed, and every replica must have served requests before the kill.
set -euo pipefail

project="${COMPOSE_FAILOVER_PROJECT:-orchestration-core-failover-$$}"
api_key="local-only-api-key-0123456789abcdef"
compose=(docker compose -p "$project" -f compose.yaml -f compose.scale.yaml)
codes="$(mktemp)"

cleanup() {
  status=$?
  if [[ $status -ne 0 ]]; then "${compose[@]}" logs --tail=30 api balancer >&2 || true; fi
  "${compose[@]}" down --volumes --remove-orphans
  rm -f "$codes"
}
trap cleanup EXIT

export API_PORT=0 API_KEY="$api_key" API_REPLICAS=3
"${compose[@]}" up "${COMPOSE_BUILD_FLAG:---build}" --detach --wait
url="http://$("${compose[@]}" port balancer 8080)"

create() {
  curl --silent --output /dev/null --write-out '%{http_code}\n' --max-time 25 \
    --request POST "$url/v1/runs" \
    --header 'Content-Type: application/json' --header "X-API-Key: $api_key" \
    --header "Idempotency-Key: failover-run-$1" \
    --data '{"profile":{"key":"synthetic-echo","version":"1"},"sample_count":1}'
}
export -f create
export url api_key

seq 1 60 | xargs -P 8 -I{} bash -c 'create {}' >> "$codes"
served="$("${compose[@]}" logs --no-log-prefix balancer | sed -n 's/.* via \([0-9.]*\):8080 .*/\1/p' | sort -u | wc -l)"
test "$served" -eq 3 || { echo "traffic reached $served of 3 replicas" >&2; exit 1; }

seq 61 400 | xargs -P 8 -I{} bash -c 'create {}' >> "$codes" &
traffic=$!
sleep 0.3
kill -0 "$traffic" || { echo "traffic ended before the kill" >&2; exit 1; }
docker kill "$("${compose[@]}" ps --quiet api | head -1)" > /dev/null
wait "$traffic"

accepted="$(grep -c '^202$' "$codes" || true)"
runs="$("${compose[@]}" exec -T postgres psql -U orchestration -d orchestration -Atc 'SELECT count(*) FROM runs')"
moved="$("${compose[@]}" logs --no-log-prefix balancer | grep -c ' via [^(]*, ' || true)"
echo "accepted $accepted of 400 creates, $runs runs stored, $moved requests moved off the killed replica"
test "$accepted" -eq 400 && test "$runs" -eq 400
