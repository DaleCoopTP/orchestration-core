# Load test

`make load-test` builds the binaries, starts PostgreSQL in Docker and local API,
worker and model processes, submits runs through the public API and prints
throughput and latency. Every number except queue wait comes from PostgreSQL
timestamps; queue wait is read from the workers' histograms.

The model is `dummybot`, which waits a random 1–3 s per call. One dialogue is
four calls in a row plus one judge call, so it needs about 10 s of model time.

| Variable | Default | Meaning |
| --- | --- | --- |
| `RUNS`, `SAMPLES` | 10, 100 | Runs to create and dialogues per run |
| `WORKER_CONCURRENCY` | 4 | Tasks processed at once by each worker |
| `WORKER_DATABASE_MAX_CONNS` | driver default | Connection pool of each worker |
| `DIALOGUE_WORKERS`, `JUDGE_WORKERS` | 1, 1 | Worker processes |
| `LATENCY_MIN`, `LATENCY_MAX` | 1s, 3s | Model latency range |
| `BIN_DIR` | built from the tree | Use `api`, `worker` and `migrate` from here, to compare versions |
| `DATABASE_URL` | container | Use an existing empty database |
| `JSON` | unset | Print the report as JSON |
| `KEEP_LOGS` | unset | Copy process logs to this directory |

## Results

One run per row on a 4-core machine shared by PostgreSQL, the workers and the
model, 23 December 2026.

Model latency 1–3 s:

| Dialogue workers × slots | Judge workers × slots | Dialogues | Throughput | Dialogue p95 |
| --- | --- | --- | --- | --- |
| 1 × 4 (before) | 1 × 4 | 25 | 0.4/s | 55 s |
| 4 × 4 (before) | 2 × 4 | 100 | 1.8/s | 52 s |
| 1 × 100 | 1 × 100 | 500 | 10.6/s | 44 s |
| 2 × 200 | 1 × 200 | 2000 | 40.7/s | 44 s |
| 2 × 500 | 1 × 500 | 4000 | 95.0/s | 35 s |
| 4 × 500 | 2 × 500 | 8000 | 184.6/s | 36 s |

"Before" is commit 6fa0054, where the slot count was fixed. All dialogues are
submitted at once, so latency is mostly time spent in the backlog.

Instant model, 50 runs of 100 dialogues, which shows the orchestration cost alone:

| | Before | After |
| --- | --- | --- |
| Throughput | 241/s | 251/s |
| Run completion after its last task, p95 | 12.6 s | 0.05 s |

## Where the limit is

With an instant model throughput stays near 260 dialogues/s whether one or four
workers of 100 slots run, so this machine is the limit, not the slot count. Claims
took 17% of PostgreSQL execution time in that state and connections mostly waited
for the client, so batch claims and `LISTEN/NOTIFY` would not move this number much.

A worker holds no database connection while it waits for the model: 500 slots ran
on a pool of 8.
