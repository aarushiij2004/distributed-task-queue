# Distributed Task Queue

A background job processing system built with FastAPI, Redis, and PostgreSQL — priority scheduling, delayed/retry jobs, a dead letter queue, distributed locking with renewal, and crash recovery, with Prometheus metrics throughout.

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [How It Works](#how-it-works)
- [Failure Recovery](#failure-recovery)
- [API Reference](#api-reference)
- [Quick Start](#quick-start)
- [Deployment](#deployment)
- [Testing](#testing)
- [Benchmarks](#benchmarks)
- [Future Improvements](#future-improvements)

---

## Overview

| Layer | Technology |
|---|---|
| API | FastAPI + Uvicorn |
| Queue | Redis 7 (sorted sets) |
| Persistence | PostgreSQL 15 |
| ORM | SQLAlchemy 2.0 (async) + asyncpg |
| Migrations | Alembic |
| Metrics | Prometheus client |
| Load testing | Locust |
| Containers | Docker + Docker Compose |

---

## Architecture

```mermaid
flowchart TD
    Client([Client]) -->|POST /jobs| API[FastAPI]
    API -->|write job row| PG[(PostgreSQL)]
    API -->|has run_at?| Decision{run_at set?}
    Decision -->|no, ready now| Ready[("queue:ready<br/>score = priority 1-10")]
    Decision -->|yes, future time| Scheduled[("queue:scheduled<br/>score = due timestamp")]
    Scheduled -->|promoter loop, ~1s<br/>restores original priority| Ready
    Ready -->|atomic pop + claim| Worker1[Worker 1]
    Ready -->|atomic pop + claim| Worker2[Worker 2]
    Ready -->|atomic pop + claim| WorkerN[Worker N]
    Worker1 & Worker2 & WorkerN -->|lock + processing claim| Processing[("queue:processing<br/>visibility timeout")]
    Worker1 & Worker2 & WorkerN -->|success / failure| PG
    Worker1 & Worker2 & WorkerN -.->|max_retries exceeded| DLQ[("queue:dead")]
    Reaper[Reaper loop] -.->|requeue if claim stale<br/>+ no active lock| Ready
    Processing -.-> Reaper
    Worker1 & Worker2 & WorkerN --> Metrics[Prometheus /metrics]
```

**Why two separate Redis sorted sets, not one?**
An earlier version stored everything in a single `queue:jobs` set: priority jobs scored `1–10`, delayed/retry jobs scored a future Unix timestamp (~1.7 billion). That has a real bug — once a delayed job becomes due, its score is still a huge timestamp, so `ZRANGEBYSCORE` (ascending order) always returns *any* fresh priority job first, even priority 10 (the lowest). Delayed and retried jobs could starve indefinitely under continuous traffic. Splitting into `queue:ready` (priority-only scores) and `queue:scheduled` (timestamp scores), with a worker-side promoter loop moving jobs across once they're due, fixes this: a promoted job's score becomes its actual priority, so it competes fairly with everything else in `queue:ready`.

### Request lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant A as FastAPI
    participant P as PostgreSQL
    participant R as Redis
    participant W as Worker

    C->>A: POST /jobs
    A->>P: INSERT job (status=PENDING)
    A->>R: ZADD queue:ready or queue:scheduled
    A-->>C: 201 {id, status: PENDING}

    W->>R: pop job + record claim (atomic)
    W->>R: SET lock:job:{id} NX EX 30
    W->>P: UPDATE status=RUNNING
    W->>W: execute handler
    alt success
        W->>P: UPDATE status=SUCCESS, result
    else failure, retries left
        W->>P: UPDATE status=PENDING, attempts+=1
        W->>R: ZADD queue:scheduled (backoff delay)
    else failure, max_retries exceeded
        W->>P: UPDATE status=DEAD
        W->>R: ZADD queue:dead
    end
    W->>R: clear claim + release lock

    C->>A: GET /jobs/{id}
    A->>P: SELECT job
    A-->>C: {id, status, result}
```

---

## Features

- **Priority scheduling** — jobs run in priority order (1 = highest, 10 = lowest)
- **Delayed jobs** — schedule a job for a future `run_at` timestamp
- **Exponential backoff retry** — configurable `max_retries`, backoff with jitter
- **Dead letter queue** — permanently failed jobs are inspectable and replayable
- **Distributed locking with renewal** — prevents duplicate execution, even for long-running jobs
- **Crash recovery** — a reaper requeues jobs orphaned by a worker crash
- **Idempotency keys** — safe to retry a submission without creating duplicate jobs
- **Rate limiting** — Redis-backed sliding window on the API
- **Prometheus metrics** — queue/scheduled/processing/DLQ depth, job duration, retry counts
- **Health checks** — separate liveness (`/health/live`) and readiness (`/health/ready`) endpoints that actually check Redis and Postgres, not just "the process is up"
- **One real workload** — `resize_image` actually resizes images with Pillow (the other job types are simulated with `asyncio.sleep`, which is fine for load-testing queue throughput but isn't "real" work)

---

## How It Works

**Distributed locks, and why they're renewed.**
After a job is popped off `queue:ready`, the worker sets `SET lock:job:{id} worker_id NX EX 30`. `NX` = only set if the key doesn't exist, so if two workers somehow raced on the same job, only one gets the lock. Release is an atomic Lua script that only deletes the lock if it's still owned by the releasing worker — otherwise a worker whose lock already expired could delete a different worker's active lock on the same job. While a job is executing, a background task renews both the lock's TTL and the processing-claim's visibility timeout every ~10s — without this, a job that legitimately runs longer than the lock TTL would look abandoned to the reaper and get picked up by a second worker while the first is still running it.

**Retry flow.**
`FAILED` → calculate `delay = 5 * 2^attempts ± 10% jitter` → job goes to `queue:scheduled` → promoted to `queue:ready` once due → re-processed. After `max_retries` total attempts (including the first) → `DEAD` → moved to the dead-letter queue. `max_retries` counts total attempts, not additional retries after the first — `max_retries=3` means 3 total executions before DLQ, not 4.

---

## Failure Recovery

**Recovering jobs when a worker crashes mid-job.**
Popping a job off `queue:ready` also records a claim in `queue:processing` with a visibility timeout (60s default). If a worker crashes before finishing (OOM-killed, network partition, etc.), that claim goes stale. A reaper task periodically checks for stale claims with no active lock behind them, and requeues those jobs — a scoped version of the classic message-queue visibility-timeout pattern. This is why the claim is renewed alongside the lock: a genuinely slow job shouldn't be mistaken for a crashed one.

**Delivery semantics, stated carefully.** This implements *at-least-once-style* processing via visibility timeouts, claim renewal, and stale-job recovery — not a formally guaranteed at-least-once system. Two known gaps:
- Job submission writes to Postgres and Redis as two separate steps. If the Redis enqueue fails after the DB commit (or vice versa), the two can drift out of sync. A full fix is an outbox pattern (write an "outbox" row in the same DB transaction, then a separate process publishes to Redis and marks it published) — worth discussing in an interview, not implemented here since it's real operational complexity for a project at this scale.
- Extremely tight crash windows (e.g. a worker dying in the few milliseconds between committing `RUNNING` and the renewal task's first tick) aren't fully closed, though the visibility timeout bounds how long such a job can be stuck.

Redis sorted sets work well at this project's scale, but they're not a substitute for a real broker's guarantees (consumer groups, exactly-once semantics, etc.) — an intentional simplicity tradeoff, not an oversight.

---

## API Reference

All endpoints require the header: `X-API-Key: dev-secret-key`

### Submit a job
```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-key" \
  -d '{"payload": {"type": "send_email", "to": "hi@example.com", "subject": "Hello"}, "priority": 1}'
```

### Check job status
```bash
curl http://localhost:8000/jobs/<job_id> -H "X-API-Key: dev-secret-key"
```

### List all jobs
```bash
curl "http://localhost:8000/jobs?status=PENDING&limit=20" -H "X-API-Key: dev-secret-key"
```

### Cancel a pending job
```bash
curl -X DELETE http://localhost:8000/jobs/<job_id> -H "X-API-Key: dev-secret-key"
```

### Submit a delayed job (runs after 30 seconds)
```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-key" \
  -d '{"payload": {"type": "noop"}, "run_at": "2026-01-01T12:00:30Z"}'
```

### Submit with idempotency key (safe to retry)
```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-key" \
  -d '{"payload": {"type": "noop"}, "idempotency_key": "my-unique-op-123"}'
```

### Test retry logic (flaky job, fails 70% of the time)
```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-key" \
  -d '{"payload": {"type": "flaky_job", "fail_rate": 0.8}, "max_retries": 3}'
```

### Resize an image (the one real, non-simulated workload)
```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-key" \
  -d '{"payload": {"type": "resize_image", "image_url": "https://example.com/photo.jpg", "width": 200, "height": 200}}'
```

### Inspect dead letter queue
```bash
curl http://localhost:8000/jobs/dlq -H "X-API-Key: dev-secret-key"
```

### Retry a dead job
```bash
curl -X POST http://localhost:8000/jobs/dlq/<job_id>/retry -H "X-API-Key: dev-secret-key"
```

### Health checks
```bash
curl http://localhost:8000/health/live    # is the process up at all
curl http://localhost:8000/health/ready   # are Redis + Postgres actually reachable
```

### Available job types

| Type | Payload fields | What it does |
|---|---|---|
| `noop` | — | Does nothing. For load testing. |
| `send_email` | `to`, `subject` | Simulated — `asyncio.sleep` |
| `resize_image` | `image_base64` or `image_url`, `width`, `height` | **Real** — actually resizes with Pillow |
| `generate_report` | `report_type` | Simulated — `asyncio.sleep` |
| `flaky_job` | `fail_rate` (0.0–1.0) | Fails randomly. Use to exercise retries. |

---

## Quick Start

```bash
# 1. Clone and enter the project
git clone <your-repo>
cd taskqueue

# 2. Copy env file
cp .env.example .env

# 3. Start everything (1 worker)
docker compose up --build

# 4. Start with 3 workers (recommended)
docker compose up --build --scale worker=3
```

API is live at: http://localhost:8000
Swagger docs: http://localhost:8000/docs
Prometheus metrics: http://localhost:8000/metrics
Worker metrics: http://localhost:9090/metrics

---

## Deployment

Local `docker compose up` proves the stack runs — it doesn't prove it's deployed anywhere. For an actual live deployment (Render, Railway, Fly.io, or similar):

- Provision managed Postgres and Redis add-ons rather than the Docker Compose containers
- Set `API_KEY`, `DATABASE_URL`, `REDIS_URL` from the platform's secrets manager — never commit real credentials, and don't reuse the `dev-secret-key` default from `.env.example`
- Don't expose Postgres (`5432`) or Redis (`6379`) ports publicly — only the API and worker need to reach them, over the platform's internal network
- Run `alembic upgrade head` as a release/predeploy step, not manually after the fact
- Point a platform health check at `/health/ready`, not `/health/live` — liveness alone won't catch a dead DB connection

*(This project isn't deployed yet — see Future Improvements.)*

---

## Testing

Because the API and worker services each run in their own container with their own flat set of modules (`config.py`, `database.py`, `models.py`, etc.), their test suites run as two separate `pytest` invocations to avoid module-name collisions:

```bash
pip install -r tests/requirements.txt

# API tests (SQLite in-memory DB + fakeredis instead of real Postgres/Redis)
cd api && PYTHONPATH=. pytest ../tests/api -c ../pytest.ini -v

# Worker tests (fakeredis)
cd worker && PYTHONPATH=. pytest ../tests/worker -c ../pytest.ini -v
```

Both suites also run automatically in CI on every push via `.github/workflows/tests.yml`.

**Concurrency check (needs a real Postgres, not SQLite).** The idempotency-key race fix can't be meaningfully proven with SQLite, since it serializes writes on a single connection and hides the race. Against the actual `docker compose up` stack:
```bash
pip install httpx
python tests/concurrency_check.py
```
This fires 20 simultaneous submissions with the same idempotency key at the live API and asserts they all resolve to one job id.

---

## Benchmarks

```bash
pip install locust
locust -f locustfile.py --host http://localhost:8000
```

Open http://localhost:8089, set your user count and spawn rate, and run for a few minutes.

*Numbers not included here yet — run the load test against your own `docker compose up --scale worker=N` and record real throughput/latency at a few different worker counts rather than trusting invented figures. A results table (workers vs. req/s vs. p50/p95 latency) belongs here once measured.*

---

## Future Improvements

Deliberately not done, in rough priority order:

- **Measure and publish real benchmark numbers** (see above) — this is the top priority before calling the project "done"
- **Live deployment** with a public URL
- **Screenshots/GIF** of Swagger UI, Prometheus metrics, and the Locust dashboard once there's a live instance to capture them from
- **Outbox pattern** for the Postgres/Redis dual-write consistency gap described above
- A small monitoring dashboard (queue depths, throughput, worker status) — nice for demos, not required for the backend to be correct

Deliberately **not** planned, even with more time: Kafka/RabbitMQ, Kubernetes, OAuth, a React frontend, or Celery-style chains/groups/chords. None of these would meaningfully increase what this project demonstrates relative to the effort — the priority queue mechanics already show the same distributed-systems thinking, and stacking on more infrastructure just for resume keywords tends to read as less focused, not more capable.
