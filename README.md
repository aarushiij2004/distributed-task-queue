# Distributed Task Queue

A scalable background job processing system inspired by Celery. The project provides asynchronous task execution using a producer-consumer architecture with Redis, PostgreSQL, and FastAPI. It supports retries, delayed jobs, priority scheduling, dead-letter queues, distributed locking, and monitoring.

---

## Features

- Asynchronous background task execution
- Producer–Consumer architecture
- Redis-based task queue
- PostgreSQL task persistence
- Priority-based scheduling
- Delayed job execution
- Automatic retry with exponential backoff
- Dead Letter Queue (DLQ)
- Distributed worker locking
- Lock renewal during long-running jobs
- Crash recovery and stale job reprocessing
- REST APIs using FastAPI
- Prometheus metrics
- Dockerized deployment
- Automated testing with GitHub Actions

---

## Tech Stack

- FastAPI
- Python
- Redis
- PostgreSQL
- SQLAlchemy
- Alembic
- Docker
- Docker Compose
- Prometheus
- GitHub Actions
- Pytest

---

## System Overview

```
                +----------------+
                |     Client     |
                +-------+--------+
                        |
                POST /jobs
                        |
                        v
               +----------------+
               |  FastAPI API   |
               +-------+--------+
                       |
      Stores metadata in PostgreSQL
                       |
             Pushes task to Redis
                       |
                       v
               +----------------+
               |     Redis      |
               | Priority Queue |
               +-------+--------+
                       |
              Worker fetches task
                       |
                       v
               +----------------+
               | Background     |
               | Worker         |
               +-------+--------+
                       |
          Executes task & updates DB
                       |
                       v
               +----------------+
               | PostgreSQL     |
               +----------------+
```

---

## Workflow

1. Client submits a job through the REST API.
2. FastAPI stores job metadata in PostgreSQL.
3. The job is pushed into a Redis priority queue.
4. A worker fetches the highest-priority available task.
5. The worker acquires a distributed lock before execution.
6. Long-running tasks periodically renew the lock.
7. On success, the job status is updated.
8. Failed jobs are retried using exponential backoff.
9. Jobs exceeding retry limits are moved to the Dead Letter Queue.

---

## Reliability Features

- Priority scheduling
- Delayed task execution
- Visibility timeout
- Distributed locking
- Lock renewal
- Automatic retries
- Dead Letter Queue
- Crash recovery
- Prometheus monitoring

---

## Running Locally

Clone the repository

```bash
git clone https://github.com/aarushiij2004/distributed-task-queue.git
cd distributed-task-queue
```

Create environment file

```bash
cp .env.example .env
```

Start services

```bash
docker compose up --build
```

The following services will start:

- FastAPI API
- Redis
- PostgreSQL
- Worker

---

## API Endpoints

| Method | Endpoint | Description |
|---------|----------|-------------|
| POST | `/jobs` | Submit a new job |
| GET | `/jobs/{id}` | Get job status |
| GET | `/jobs` | List jobs |
| POST | `/jobs/{id}/retry` | Retry a failed job |
| GET | `/jobs/dlq` | View Dead Letter Queue |

---

## Testing

Run tests

```bash
pytest
```

The project also includes a GitHub Actions workflow for automated testing.

---
