from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/taskqueue"
    redis_url: str = "redis://localhost:6379"
    api_key: str = "secret-api-key-change-me"
    base_retry_delay: float = 2.0

    class Config:
        env_file = ".env"


settings = Settings()
