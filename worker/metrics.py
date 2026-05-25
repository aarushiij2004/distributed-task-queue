from prometheus_client import Counter, Gauge, Histogram, start_http_server
from config import settings


jobs_processed = Counter(
    "worker_jobs_processed_total",
    "Total jobs processed by this worker",
    ["status"],  # labels: success, failed, dead
)

job_duration = Histogram(
    "worker_job_duration_seconds",
    "Time spent executing a job",
    buckets=[0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0],
)

retry_count = Counter(
    "worker_retries_total",
    "Total number of job retries",
)

worker_active_jobs = Gauge(
    "worker_active_jobs",
    "Number of jobs currently being processed",
)


def start_metrics_server():
    start_http_server(settings.METRICS_PORT)
    print(f"Prometheus metrics on :{settings.METRICS_PORT}/metrics")
