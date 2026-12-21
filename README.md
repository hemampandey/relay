# Relay

[![CI](https://github.com/hemampandey/relay/actions/workflows/ci.yml/badge.svg)](https://github.com/hemampandey/relay/actions/workflows/ci.yml)

**Relay is a distributed task queue for LLM workloads, written in Go.**
Applications hand it slow, failure-prone AI jobs ("generate 20 MCQs from this
chapter") and get an ID back in milliseconds. Relay queues the jobs on Redis
Streams, runs them on a pool of workers, and makes sure each one finishes
despite the things that go wrong with LLM APIs: 30–60 second responses, rate
limits (HTTP 429), timeouts and 5xx errors, workers crashing mid-job, and users
double-clicking "Generate". It also tracks tokens and cost for every job.

## Results at a glance

All numbers were measured on one laptop (Apple M3, 8 GB RAM) running the whole
stack in Docker; see [docs/BENCHMARKS.md](docs/BENCHMARKS.md) for settings,
raw data and analysis.

| What | Result |
|---|---|
| **Chaos test** | 100,000 jobs, a worker SIGKILLed every ~11 s (26 kills), 5% provider errors and 2% rate limits: **0 jobs lost**, 0 double-recorded results, **0.18% of jobs executed twice** (at-least-once delivery), 341 jobs/s sustained |
| **API** | Accepts **6,000+ jobs/s with p99 latency under 10 ms** |
| **Scaling** | 1 → 8 workers: **7.7x** throughput (37 → 289 jobs/s, LLM at 100 ms per call) |
| **Optimization** | pprof traced worker CPU to re-opening TCP connections on every LLM call; pooling them cut connections **555 → 31** per 640 calls and worker **CPU per job by 11%** |

![Grafana during the 100k-job chaos run: throughput steady near 370 jobs/s while the queue drains from 94k to 0; 185 jobs reclaimed from killed workers, 0 dead](docs/images/grafana-chaos-run.jpg)

*The provisioned Grafana dashboard during the chaos run. "Succeeded" reads
93k rather than 100k because a killed worker's last counts die with it before
Prometheus scrapes them; the checker, which reads Postgres, confirmed all
100,000.*

## Architecture

```mermaid
flowchart LR
    C[Client apps] -->|POST /v1/jobs| API[API service]
    API -->|1. insert job| PG[(PostgreSQL<br/>source of truth)]
    API -->|2. XADD job ID| RS[(Redis Streams<br/>high + normal)]
    RS -->|XREADGROUP| W[Workers x N]
    W -->|claim / save outcome| PG
    W -->|rate-limit tokens<br/>Lua script| RL[(Redis token buckets)]
    W -->|completion| LLM[LLM provider<br/>mock / OpenAI]
    W -->|retry later| DS[(Redis delayed set)]
    S[Scheduler] -->|due jobs back on stream| RS
    S -->|XAUTOCLAIM stuck jobs| RS
    DS --> S
    W & API & S -->|/metrics| P[Prometheus] --> G[Grafana]
```

**How one job flows:** the API saves the job in Postgres and puts only its ID
on a Redis stream. A worker reads the ID, marks the job `running` with a
conditional update, waits for rate-limit capacity, calls the LLM, saves the
outcome, and only then acknowledges the message. Failures are classified:
retryable ones (timeouts, 5xx, 429) go to a delayed set with exponential
backoff and full jitter; the rest, or jobs out of attempts, go to the
dead-letter queue. If a worker dies, its unacknowledged message is reclaimed
by the scheduler and run again.

## Features

- **At-least-once delivery, exactly-once results.** Messages are acknowledged
  only after the outcome is saved; every state change is a conditional update
  (`WHERE state = ... AND attempt = ...`), so a stale worker can never
  overwrite a newer result.
- **Crash recovery.** Heartbeats keep long LLM calls alive; jobs from dead
  workers are reclaimed with `XAUTOCLAIM`; workers shut down gracefully on
  SIGTERM, finishing in-flight jobs within a deadline.
- **Retries and a dead-letter queue**, with backoff, full jitter, `Retry-After`
  support, and a manual retry endpoint.
- **Idempotency keys**, safe under concurrent duplicate requests (enforced by a
  unique index, not application code).
- **Per-provider rate limiting** shared by all workers: a token bucket for
  requests and tokens per minute in a Redis Lua script, with **AIMD** slow-down
  on 429s.
- **Strict priorities** (`high` before `normal`), delayed jobs (`run_at`) and
  cancellation.
- **Cost tracking** per job from a per-model price table.
- **Observability:** Prometheus metrics from every process, a provisioned
  Grafana dashboard, structured JSON logs with `job_id`, `attempt` and `worker`.
- **Web dashboard**, built into the API: submit and track jobs, browse and
  cancel them, retry failed ones, and copy examples for connecting your own app.

## Quickstart

Requires Docker and Go. One command starts Postgres, Redis, the API, two
workers, the scheduler, a mock LLM, Prometheus and Grafana:

```bash
make up
```

Then open **the dashboard at http://localhost:8080** (enter the local
development key `dev-secret-key`) and Grafana at http://localhost:3000
(dashboard "Relay", no login needed locally).

![The Relay dashboard: the job lifecycle drawn as a transit line with live counts per state; a tracked job's marker has reached Succeeded](docs/images/dashboard.jpg)

*The dashboard draws the job lifecycle as a transit line. Each state is a
station with a live count; retries loop back to Queued; failed and cancelled
jobs end on sidings. A submitted job's marker moves along the line as its
state changes.*

**Submit a job** (the local development API key is `dev-secret-key`):

```bash
curl -s -X POST localhost:8080/v1/jobs \
  -H 'X-API-Key: dev-secret-key' -H 'Idempotency-Key: demo-1' \
  -d '{"type":"llm.completion","provider":"mock","priority":"high",
       "payload":{"model":"small","prompt":"Generate 5 MCQs about photosynthesis"}}'
```

**Check on it** (use the `id` from the response):

```bash
curl -s localhost:8080/v1/jobs/<id> -H 'X-API-Key: dev-secret-key'
```

```json
{
  "id": "a034de40-3140-44de-9c99-c5606baeeaa0",
  "state": "succeeded",
  "attempt": 1,
  "result": { "text": "mock small completion (36 chars of prompt)" },
  "tokens_in": 9,
  "tokens_out": 150,
  "cost_usd": 0.000061,
  "...": "..."
}
```

**Other endpoints:**

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/jobs` | Submit a job; `202 Accepted` with its ID. Optional `Idempotency-Key` header, `priority`, `max_attempts` (1–20), `run_at` |
| `GET` | `/v1/jobs/{id}` | Status, attempts, result or error, tokens, cost |
| `GET` | `/v1/jobs` | Your recent jobs, newest first. Optional `state` and `limit` (1–100) |
| `POST` | `/v1/jobs/{id}/cancel` | Cancel a job that hasn't started |
| `GET` | `/v1/stats` | Your jobs per state (last 24 h), queue depth, enabled providers |
| `GET` | `/v1/dlq` | List your dead-lettered jobs |
| `POST` | `/v1/dlq/{id}/retry` | Send a dead job back to the queue with a fresh set of attempts |
| `GET` | `/healthz`, `/readyz` | Liveness; readiness checks Postgres and Redis |
| `GET` | `/metrics` | Prometheus metrics |
| `GET` | `/` | The web dashboard |

All settings are environment variables; see [`.env.example`](.env.example).

## Testing

```bash
make test          # unit tests, with the race detector
make integration   # end-to-end tests against real Postgres and Redis (testcontainers)
make loadtest      # k6 benchmarks: API rate sweep, worker scaling, per-job overhead
make chaos         # 100k jobs while killing workers, then verify nothing was lost
```

The integration tests cover the core path, retries, dead-lettering, delayed
jobs, cancellation, reclaiming a crashed worker's job, heartbeats, graceful
shutdown, 20 concurrent identical idempotent submits, the dual-write sweeper,
stream trimming, the rate limiter under 10 concurrent callers, AIMD, priority
and cost. CI runs lint, unit tests, integration tests and image builds on every
push and pull request.

## Project layout

```
cmd/            api, worker, scheduler and mockllm entry points
internal/
  api/          HTTP handlers, auth, validation, request metrics
  ui/           the web dashboard (HTML, CSS, JS embedded in the API binary)
  job/          job model, state machine, Postgres repository
  queue/        Redis Streams, delayed set, dead-letter stream, reclaiming
  worker/       job execution, heartbeats, graceful shutdown
  scheduler/    promotes due jobs, reclaims stuck ones, sweeps, trims
  ratelimit/    token buckets and AIMD (Lua scripts)
  retry/        backoff with jitter, error classification
  provider/     provider interface, mock and OpenAI adapters
  cost/         price table and cost calculation
  metrics/      Prometheus metrics and queue collector
migrations/     Postgres schema
deploy/         Compose files (dev and prod), Prometheus and Grafana config
integration/    integration tests
loadtest/       k6 scripts, benchmark runner and raw results
chaos/          chaos script, checker and results
docs/           design decisions, benchmarks, deployment, interview notes
```

## Documentation

- [Design decisions](docs/design-decisions.md): why Redis Streams, why
  at-least-once, why Postgres is the source of truth, the rate-limiting
  algorithm, how the visibility timeout was chosen.
- [Benchmarks](docs/BENCHMARKS.md): every measurement, its settings and raw data.
- [Deployment](docs/deploy.md): CI/CD to GHCR and any Linux server.
- [Interview notes](docs/interview-notes.md): likely questions with answers
  based on the code.

## Deployment status

CI builds the four images on every push and publishes them to GitHub Container
Registry on `main`. An SSH deploy job is ready and runs once a server is
configured; there is no permanent public deployment yet (see
[docs/deploy.md](docs/deploy.md)).

## Limitations

- Delivery is at-least-once: after a crash, a job can be executed twice (0.18%
  of jobs in the chaos test). Results are still recorded once.
- One Redis and one Postgres instance; no replication or sharding.
- Strict priority can starve `normal` jobs if `high` jobs never stop arriving.
- API keys are configured through environment variables; there are no user
  accounts.
- The rate limiter estimates tokens before a call (prompt length / 4 plus a
  reserve) and doesn't reconcile with the real usage afterwards.
