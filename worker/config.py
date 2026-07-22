from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    DATABASE_URL: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/taskqueue"
    REDIS_URL: str = "redis://localhost:6379"
    BASE_RETRY_DELAY: float = 5.0
    MAX_RETRIES: int = 3
    JOB_LOCK_TTL: int = 30
    HEARTBEAT_TTL: int = 10
    POLL_INTERVAL: float = 0.5
    HEARTBEAT_INTERVAL: float = 5.0
    METRICS_PORT: int = 9090
    VISIBILITY_TIMEOUT: float = 60.0  # how long a worker has to finish a claimed job
    REAP_INTERVAL: float = 15.0       # how often to scan for stale/orphaned claims
    PROMOTE_INTERVAL: float = 1.0     # how often to move due delayed/retry jobs to the ready queue


settings = Settings()
