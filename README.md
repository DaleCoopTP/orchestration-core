# Orchestration Core

Orchestration Core is a Go service for running reproducible multi-step evaluations. It creates an immutable evaluation run, processes dialogue and judging work asynchronously, and publishes a terminal JSON result once every item reaches a terminal state.

The module is designed for reliable PostgreSQL-backed execution: task delivery is at-least-once, ownership is fenced, retries are bounded, and maintenance work recovers expired leases and deferred finalization.

## What it does

```text
POST /v1/runs
  → atomically create run, items, and dialogue tasks
  → dialogue worker produces a bounded transcript
  → atomically enqueue judge work
  → judge worker validates and scores the evaluation
  → maintenance worker finalizes a versioned JSON result
```

Each run stores an immutable profile snapshot and reproducibility metadata. Workers execute from that persisted snapshot rather than a mutable live configuration.

## Runtime topology

Production uses one API process and three independently deployable worker roles:

| Process | Responsibility |
| --- | --- |
| `api` | Authenticated operator API, run status, and terminal result retrieval. |
| `worker --role=dialogue` | Claims and processes only dialogue tasks. |
| `worker --role=judge` | Claims and processes only judge tasks. |
| `worker --role=maintenance` | Reaps expired leases, runs recoverable finalization, samples queue health. |

`worker --role=all` runs all worker components in one process. It is intended only for local development and tests.

## Quick start

The release stack uses Docker Compose with PostgreSQL, migrations, the API, a deterministic local bot, and separate dialogue, judge, and maintenance worker services:

```sh
docker compose up --build
```

Wait until the API and each worker report readiness, then create a run using the configured API key:

```sh
curl -i \
  -X POST http://localhost:8080/v1/runs \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: replace-with-your-configured-key' \
  -H 'Idempotency-Key: example-run-0001' \
  --data '{"profile":{"key":"synthetic-echo","version":"1"},"sample_count":1}'
```

The first accepted response returns a run ID and a `Location` header. Repeating the identical command with the same idempotency key returns that same run; changing the command for an existing key returns a conflict.

Poll status:

```sh
curl \
  -H 'X-API-Key: replace-with-your-configured-key' \
  http://localhost:8080/v1/runs/<run-id>
```

Retrieve the terminal result:

```sh
curl \
  -H 'X-API-Key: replace-with-your-configured-key' \
  http://localhost:8080/v1/runs/<run-id>/result
```

The result endpoint returns `409` until finalization completes.

## Operator API

All public responses include `X-Request-ID` and `Cache-Control: no-store`.

| Endpoint | Behavior |
| --- | --- |
| `POST /v1/runs` | Creates or replays an idempotent evaluation run. Requires `X-API-Key`, `Idempotency-Key`, and JSON. |
| `GET /v1/runs/{id}` | Returns run status, item counts, task counts, timestamps, and safe technical failure details when applicable. |
| `GET /v1/runs/{id}/result` | Returns the versioned terminal JSON summary. |

Create requests use this shape:

```json
{
  "profile": { "key": "synthetic-echo", "version": "1" },
  "sample_count": 1,
  "seed": "optional-base64url-32-byte-seed"
}
```

`sample_count` is limited to 1–100. `seed` is optional; when supplied, it must decode to exactly 32 bytes. The `Idempotency-Key` is required, 8–128 ASCII characters, and may contain letters, digits, `.`, `_`, `:`, and `-`.

## Reliability model

The service provides a durable orchestration protocol, not exactly-once execution.

- Run creation is atomic: a committed run has its items and initial dialogue tasks; a rolled-back create leaves no partial graph or key binding.
- Queue claims use PostgreSQL locking with current-owner worker/token fencing. A stale worker cannot heartbeat or apply a terminal mutation.
- External calls occur outside database transactions and can be repeated after a crash or lease loss.
- Retryable failures use bounded backoff. Exhausted work becomes `dead_letter`; permanent technical failures become `failed`.
- The maintenance role reclaims expired tasks and owns periodic finalization. Without a running maintenance process, a terminal-ready run can remain pending finalization.
- Finalization uses a fixed lease and fenced commit. It writes one versioned JSON result for either a completed or technically failed run.

The system does not claim exactly-once external execution, automatic redrive of dead-letter tasks, distributed tracing, finalizer heartbeats, or full ambiguous-commit reconciliation. Those are deliberate post-v0.1 hardening areas.

## States

| Entity | States |
| --- | --- |
| Run | `running` → `aggregating` → `completed` or `failed` |
| Item | `pending` → `dialogue_done` → `scored`; technical failure transitions to `failed` |
| Task | `pending` → `leased` → `done`, `failed`, or `dead_letter` |

A domain-level failed verdict is a successful judge task (`done`). Technical failure is separate and never becomes a verdict.

## Operations

Every API and worker process exposes a dedicated admin listener:

| Endpoint | Meaning |
| --- | --- |
| `/healthz` | Process liveness only. |
| `/readyz` | Lifecycle, PostgreSQL, schema, and required component readiness. It does not call external inference providers. |
| `/metrics` | Prometheus exposition from the process-local injected registry. |

Metrics use the `orchestration_core_` prefix. Labels are fixed, low-cardinality enums; they never contain run, item, task, request, or worker identifiers, URLs, credentials, payloads, or arbitrary errors. Correlation IDs are permitted in structured logs, not metrics.

The maintenance sampler reads only aggregate task and run counts. Sampling failures are bounded, logged as sanitized operational categories, and do not stop task processing.

## Configuration

The API requires `DATABASE_URL`, `API_KEY`, `API_LISTEN_ADDR`, and `ADMIN_LISTEN_ADDR`.

Workers require `DATABASE_URL`, `WORKER_ID`, `WORKER_POLL_INTERVAL`, `WORKER_DRAIN_TIMEOUT`, `WORKER_ADMIN_LISTEN_ADDR`, and an explicit `--role`. Dialogue and judge roles additionally require the adapter settings for the components they execute.

Keep credentials and deployment-specific endpoints in process configuration. Do not place them in profiles, requests, logs, metrics, or source control.

## Development and verification

Use the fast verification gate during development:

```sh
make verify
go test -race ./...
go test -tags=integration ./test/integration/...
```

The integration suite requires a local Docker daemon for PostgreSQL test containers.

## Security and data boundaries

The public API returns safe error codes and safe technical failure categories. It does not return raw database errors, credentials, request bodies, transcripts, provider messages, profile internals, or judge payloads.

Treat the database URL, API key, provider credentials, and any real evaluation data as confidential. Use only synthetic data in local demos and tests.
