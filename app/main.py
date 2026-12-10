"""FastAPI application entrypoint."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

import psycopg
from fastapi import Depends, FastAPI, Response, status
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from app.api import events, tenants
from app.config import get_settings
from app.db import create_pool, get_pool
from app.security import KeyCache
from app.services.metrics import MetricCache


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    pool = create_pool(settings)
    # Fail at startup, not on the first request, if the database is unreachable.
    await pool.open(wait=True, timeout=30)
    app.state.pool = pool
    app.state.key_cache = KeyCache(ttl_s=settings.api_key_cache_ttl_s)
    app.state.metric_cache = MetricCache()
    try:
        yield
    finally:
        await pool.close()


app = FastAPI(title="Tenant Usage Meter", version="0.1.0", lifespan=lifespan)
app.include_router(tenants.admin)
app.include_router(tenants.router)
app.include_router(events.router)


@app.get("/health", tags=["ops"])
async def health(
    response: Response, pool: Annotated[AsyncConnectionPool, Depends(get_pool)]
) -> dict[str, str]:
    """Liveness plus a round trip to Postgres. Returns 503 if the database is unreachable."""
    try:
        async with pool.connection(timeout=2) as conn:
            await conn.execute("SELECT 1")
    except (psycopg.Error, PoolTimeout):
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {"status": "degraded", "database": "unreachable"}
    return {"status": "ok", "database": "ok"}
