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

