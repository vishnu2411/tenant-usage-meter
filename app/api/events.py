"""Event ingestion endpoint."""

from typing import Annotated

from fastapi import APIRouter, Depends, Request, status
from psycopg_pool import AsyncConnectionPool

from app.api.deps import CurrentTenant
from app.db import get_pool
from app.schemas.events import EventBatch, IngestResult
from app.services.events import ingest
from app.services.metrics import MetricCache

router = APIRouter(prefix="/v1", tags=["events"])


def get_metric_cache(request: Request) -> MetricCache:
    return request.app.state.metric_cache


@router.post("/events", status_code=status.HTTP_202_ACCEPTED)
async def post_events(
    batch: EventBatch,
    tenant: CurrentTenant,
    pool: Annotated[AsyncConnectionPool, Depends(get_pool)],
    metrics: Annotated[MetricCache, Depends(get_metric_cache)],
) -> IngestResult:
    """Record a batch of 1 to 1,000 usage events.

    Events are durable when this returns. Retrying a batch is safe: events
    whose event_id is already stored are counted as duplicates, not stored again.
    The whole batch is rejected (422) if any event is invalid.
    """
    async with pool.connection() as conn:
        metric_ids = await metrics.resolve(conn, tenant.id, {e.metric for e in batch.events})
        accepted = await ingest(conn, tenant.id, batch.events, metric_ids)
    return IngestResult(accepted=accepted, duplicates=len(batch.events) - accepted)
