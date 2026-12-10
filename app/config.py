"""Settings loaded from environment variables (see .env.example)."""

from functools import lru_cache

from pydantic import Field, SecretStr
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

    # Protects tenant and key management endpoints. No default: the app
    # refuses to start without one, so an open admin API can't ship by accident.
    admin_api_key: SecretStr = Field(min_length=16)
    # How long a resolved API key is cached in each worker. This is also the
    # longest a revoked key can keep working.
    api_key_cache_ttl_s: float = 60.0


@lru_cache
def get_settings() -> Settings:
    return Settings()
