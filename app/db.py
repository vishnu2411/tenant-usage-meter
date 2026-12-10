"""Database connection pool.

One async psycopg pool per worker process, opened on startup and closed on
shutdown. Handlers borrow a connection with `async with pool.connection()`.
"""

from fastapi import Request
from psycopg_pool import AsyncConnectionPool

from app.config import Settings


def create_pool(settings: Settings) -> AsyncConnectionPool:
    return AsyncConnectionPool(
        conninfo=settings.database_url,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        timeout=settings.db_pool_timeout_s,
        open=False,
        name="app",
    )


def get_pool(request: Request) -> AsyncConnectionPool:
    """FastAPI dependency returning the process-wide pool."""
    return request.app.state.pool
