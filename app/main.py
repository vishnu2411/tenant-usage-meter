"""FastAPI application entrypoint."""

import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

import psycopg
from fastapi import Depends, FastAPI, Response, status
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from app.api import events, tenants, usage
from app.config import get_settings
from app.db import create_pool, get_pool
from app.security import KeyCache
from app.services.metrics import MetricCache
from app.worker import RollupWorker

# uvicorn only configures its own loggers; this makes the app's (e.g. the
# rollup worker's) visible at the same level.
logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "info").upper(),
    format="%(levelname)s:     %(name)s: %(message)s",
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    pool = create_pool(settings)
    # Fail at startup, not on the first request, if the database is unreachable.
    await pool.open(wait=True, timeout=30)
    app.state.pool = pool
    app.state.key_cache = KeyCache(ttl_s=settings.api_key_cache_ttl_s)
    app.state.metric_cache = MetricCache()
    worker = RollupWorker(
        settings.database_url,
        interval_s=settings.rollup_interval_s,
        batch_rows=settings.rollup_batch_rows,
    )
    if settings.rollup_enabled:
        worker.start()
    app.state.rollup_worker = worker
    try:
        yield
    finally:
        await worker.stop()
        await pool.close()


app = FastAPI(title="Tenant Usage Meter", version="0.1.0", lifespan=lifespan)
app.include_router(tenants.admin)
app.include_router(tenants.router)
app.include_router(events.router)
app.include_router(usage.router)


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
