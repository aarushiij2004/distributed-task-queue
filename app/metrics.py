from prometheus_client import Counter, Gauge, Histogram

jobs_submitted = Counter(
    "jobs_submitted_total",
    "Total number of jobs submitted",
    ["priority"]
)

jobs_processed = Counter(
    "jobs_processed_total",
    "Total number of jobs processed by final status",
    ["status"]
)

job_duration = Histogram(
    "job_duration_seconds",
    "Time taken to process a job (seconds)",
    buckets=[0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0]
)

queue_depth_gauge = Gauge(
    "queue_depth",
    "Current number of jobs in the main queue"
)

dlq_depth_gauge = Gauge(
    "dlq_depth",
    "Current number of jobs in the dead letter queue"
)

retry_counter = Counter(
    "job_retries_total",
    "Total number of job retries scheduled"
)

active_workers_gauge = Gauge(
    "active_workers",
    "Number of currently running worker processes"
)
