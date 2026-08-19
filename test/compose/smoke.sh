#!/bin/sh
set -eu

compose_project="${COMPOSE_SMOKE_PROJECT:-orchestration-core-smoke-$$}"
published_api_port="${COMPOSE_SMOKE_API_PORT:-0}"
published_admin_port="${COMPOSE_SMOKE_ADMIN_PORT:-0}"
api_key="local-only-api-key-0123456789abcdef"
idempotency_key="${COMPOSE_SMOKE_IDEMPOTENCY_KEY:-compose-smoke-run-$$}"
seed="AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
curl_flags="--fail-with-body --silent --show-error --connect-timeout 3 --max-time 10"

cleanup() {
  docker compose -p "$compose_project" down --volumes --remove-orphans
}
trap cleanup EXIT INT TERM

API_PORT="$published_api_port" API_ADMIN_PORT="$published_admin_port" API_KEY="$api_key" \
  docker compose -p "$compose_project" up --build --detach --wait
api_endpoint="$(docker compose -p "$compose_project" port api 8080)"
test -n "$api_endpoint"
api_url="http://${api_endpoint}"

for service in api dummybot worker-dialogue worker-judge worker-maintenance; do
  docker compose -p "$compose_project" exec -T "$service" sh -c 'test "$(id -u)" -ne 0'
done

response="$(curl $curl_flags \
  --request POST "${api_url}/v1/runs" \
  --header 'Content-Type: application/json' \
  --header "X-API-Key: ${api_key}" \
  --header "Idempotency-Key: ${idempotency_key}" \
  --data "{\"profile\":{\"key\":\"synthetic-echo\",\"version\":\"1\"},\"sample_count\":1,\"seed\":\"${seed}\"}")"
run_id="$(printf '%s' "$response" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')"
test -n "$run_id"

deadline=$(( $(date +%s) + 60 ))
completed=false
while test "$(date +%s)" -lt "$deadline"; do
  status="$(curl $curl_flags \
    --header "X-API-Key: ${api_key}" \
    "${api_url}/v1/runs/${run_id}")"
  case "$status" in
    *'"status":"completed"'*) completed=true; break ;;
    *'"status":"failed"'*) printf '%s\n' "$status" >&2; exit 1 ;;
  esac
  sleep 1
done
test "$completed" = true

result="$(curl $curl_flags \
  --header "X-API-Key: ${api_key}" \
  "${api_url}/v1/runs/${run_id}/result")"
case "$result" in
  *'"terminal_status":"completed"'*|*'"terminal_status": "completed"'*) ;;
  *) printf '%s\n' "$result" >&2; exit 1 ;;
esac
