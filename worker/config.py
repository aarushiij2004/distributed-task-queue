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


settings = Settings()
