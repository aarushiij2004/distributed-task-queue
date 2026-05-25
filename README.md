# Distributed Task Queue

A production-style background job system built with FastAPI, Redis, and PostgreSQL.

**Features**: Priority scheduling · Exponential backoff retry · Dead letter queue · Distributed locking · Prometheus metrics · Rate limiting · Idempotency keys · Delayed jobs

---

## Tech Stack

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

### Inspect dead letter queue
```bash
curl http://localhost:8000/jobs/dlq -H "X-API-Key: dev-secret-key"
```

### Retry a dead job
```bash
curl -X POST http://localhost:8000/jobs/dlq/<job_id>/retry -H "X-API-Key: dev-secret-key"
```

---

## Available Job Types

| Type | Payload fields | Description |
|---|---|---|
| `noop` | — | Does nothing. For load testing. |
| `send_email` | `to`, `subject` | Simulates email send |
| `resize_image` | `url`, `width`, `height` | Simulates image resize |
| `generate_report` | `report_type` | Simulates slow report gen |
| `flaky_job` | `fail_rate` (0.0–1.0) | Fails randomly. Test retries with this. |

---

## Load Testing

```bash
pip install locust
locust -f locustfile.py --host http://localhost:8000
```

Open http://localhost:8089, set 200 users, spawn rate 10/sec.  
Run for 5 minutes. Screenshot the stats table — that's your resume data.

---

## Architecture

```
Client → FastAPI → Redis sorted set → Worker (×N) → PostgreSQL
                                           ↓
                                   Dead Letter Queue (Redis)
```

**Why Redis sorted sets?**  
`ZADD` stores each job_id with a numeric score. `ZPOPMIN` atomically removes and returns the lowest score — that's the highest priority job. Multiple workers calling `ZPOPMIN` simultaneously each get a different job. Delayed jobs use a future Unix timestamp as the score; they stay in the set until `now >= score`.

**Why distributed locks?**  
After `ZPOPMIN`, the worker sets `SET lock:job:{id} worker_id NX EX 30`. `NX` = only set if key doesn't exist. If a second worker somehow sees the same job_id, it fails to acquire the lock and skips it. The `EX 30` TTL auto-releases if the worker crashes mid-job.

**Retry flow:**  
`FAILED` → calculate `delay = 5 * 2^attempts + jitter` → `ZADD queue:jobs (now+delay) job_id` → re-processed when time arrives. After `max_retries` exceeded → `DEAD` → `ZADD queue:dead`.
