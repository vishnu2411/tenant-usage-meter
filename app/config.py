"""Settings loaded from environment variables (see .env.example)."""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql://usage:usage@localhost:5432/usage"
    # Per uvicorn worker process. Total connections = workers x max size,
    # which must stay below Postgres max_connections.
    db_pool_min_size: int = 2
    db_pool_max_size: int = 10
    # How long a request waits for a free connection before failing fast.
    db_pool_timeout_s: float = 5.0


@lru_cache
def get_settings() -> Settings:
    return Settings()
