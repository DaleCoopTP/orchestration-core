# Scaling and overload

## Several API replicas

```sh
docker compose -f compose.yaml -f compose.scale.yaml up --build --wait
```

Nginx listens on `API_PORT` and sends each request to the replica with the fewest
active requests. `API_REPLICAS` sets their number (3 by default). If a replica
fails, the request moves to another one. This is safe for `POST /v1/runs`: the
`Idempotency-Key` makes a repeated create return the existing run.

`make compose-failover` kills one of three replicas during 400 creates and checks
that all of them succeed and exactly 400 runs are stored.

Workers need no balancer. They take tasks from PostgreSQL, so another worker
process is enough to add capacity.

## Settings

| Variable | Default | Meaning |
| --- | --- | --- |
| `API_MAX_PENDING_TASKS` | 0, unlimited | Above this backlog the API answers 429 `queue_full` with `Retry-After` |
| `SIMULATOR_ENDPOINT`, `CLIENT_ENDPOINT`, `JUDGE_ENDPOINT` | | One URL or a comma-separated list to balance between |
| `SIMULATOR_RATE_LIMIT`, `CLIENT_RATE_LIMIT`, `JUDGE_RATE_LIMIT` | unlimited | Calls per second for all workers together |
| `INFERENCE_MAX_WAIT` | 30s | Longest wait for a free endpoint inside one call |

The backlog limit is soft: creates that run at the same moment can exceed it by
their own size. An empty queue accepts a run of any size.

## Model endpoints

- A call goes to the available endpoint with the fewest calls in flight. When a
  request fails, it moves to an endpoint not tried yet.
- Five failures in a row take an endpoint out for five seconds. Then one probe
  call decides whether it returns.
- `Retry-After` on 429 or 503 pauses that endpoint only. If no endpoint frees up
  within `INFERENCE_MAX_WAIT`, the task is retried no earlier than allowed.
- Endpoint state is kept per worker process. Rate limits are shared through
  PostgreSQL.

## Metrics

`inference_requests_total`, `inference_rate_limit_wait_seconds` and
`inference_breaker_open`, all with the `orchestration_core_` prefix.
