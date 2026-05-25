from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    DATABASE_URL: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/taskqueue"
    SYNC_DATABASE_URL: str = "postgresql://postgres:postgres@localhost:5432/taskqueue"
    REDIS_URL: str = "redis://localhost:6379"
    API_KEY: str = "dev-secret-key"
    BASE_RETRY_DELAY: float = 5.0
    MAX_RETRIES: int = 3
    JOB_LOCK_TTL: int = 30
    HEARTBEAT_TTL: int = 10
    RATE_LIMIT_PER_MINUTE: int = 10000


settings = Settings()
