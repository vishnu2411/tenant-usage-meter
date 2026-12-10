"""Read API: aggregated usage and raw events for the calling tenant."""

from datetime import UTC, datetime, timedelta
from typing import Annotated
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from fastapi import APIRouter, Depends, HTTPException, Query, status
from psycopg_pool import AsyncConnectionPool

from app.api.deps import CurrentTenant
from app.db import get_pool
from app.schemas.events import MetricName
from app.schemas.usage import (
    Bucket,
    EventOut,
    EventPage,
    Granularity,
    MetricUsage,
    Totals,
    UsageResponse,
)
from app.services import usage as svc

router = APIRouter(prefix="/v1", tags=["usage"])
Pool = Annotated[AsyncConnectionPool, Depends(get_pool)]

# Bounds the work any single request can cause.
MAX_RANGE = {
    Granularity.hour: timedelta(days=31),
    Granularity.day: timedelta(days=400),
    Granularity.month: timedelta(days=400),
}
MAX_EVENTS_RANGE = timedelta(days=31)


def bad_request(msg: str) -> HTTPException:
    return HTTPException(422, msg)


def check_range(start: datetime, end: datetime, max_range: timedelta) -> None:
    if start.tzinfo is None or end.tzinfo is None:
        raise bad_request("from and to must include a time zone, e.g. 2026-12-01T00:00:00Z")
    if start >= end:
        raise bad_request("from must be before to")
    if end - start > max_range:
        raise bad_request(f"range too long: at most {max_range.days} days for this request")


def floor_hour(t: datetime) -> datetime:
    return t.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def ceil_hour(t: datetime) -> datetime:
    floored = floor_hour(t)
    return floored if floored == t else floored + timedelta(hours=1)


@router.get("/usage", response_model_by_alias=True)
async def get_usage(
    tenant: CurrentTenant,
    pool: Pool,
    start: Annotated[datetime, Query(alias="from", description="Inclusive, with time zone.")],
    end: Annotated[datetime, Query(alias="to", description="Exclusive, with time zone.")],
    granularity: Granularity = Granularity.day,
    metric: Annotated[MetricName | None, Query(description="Omit for all metrics.")] = None,
    tz: Annotated[str, Query(description="IANA zone for day/month boundaries.")] = "UTC",
) -> UsageResponse:
    """Usage totals per metric, bucketed by hour, day or month.

    Served from hourly rollups plus not-yet-merged deltas, so results are exact
    and include events ingested a moment ago. `from`/`to` are widened to whole
    hours. Day and month boundaries use `tz`; for zones with a 30- or 45-minute
    offset (e.g. Asia/Kolkata), an hour straddling midnight is counted in the day
    it starts in.
    """
    check_range(start, end, MAX_RANGE[granularity])
    try:
        ZoneInfo(tz)
    except (ZoneInfoNotFoundError, ValueError):
        raise bad_request(f"unknown time zone: {tz}") from None
    start, end = floor_hour(start), ceil_hour(end)

    async with pool.connection() as conn:
        rows = await svc.usage(conn, tenant.id, start, end, granularity.value, tz, metric)

    by_metric: dict[str, MetricUsage] = {}
    for name, bucket, quantity, events in rows:
        m = by_metric.get(name)
        if m is None:
            m = by_metric[name] = MetricUsage(
                metric=name, total=Totals(quantity=0, events=0), buckets=[]
            )
        m.buckets.append(Bucket(start=bucket, quantity=quantity, events=events))
        m.total.quantity += quantity
        m.total.events += events
    return UsageResponse(
        from_=start, to=end, granularity=granularity, tz=tz, metrics=list(by_metric.values())
    )


@router.get("/events")
async def get_events(
    tenant: CurrentTenant,
    pool: Pool,
    start: Annotated[datetime, Query(alias="from", description="Inclusive, with time zone.")],
    end: Annotated[datetime, Query(alias="to", description="Exclusive, with time zone.")],
    metric: MetricName | None = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
    cursor: Annotated[str | None, Query(description="next_cursor from the previous page.")] = None,
) -> EventPage:
    """Raw events in time order, newest last, with cursor pagination.

    Each page costs the same however deep you go: the cursor seeks directly to
    the next row instead of skipping an offset.
    """
    check_range(start, end, MAX_EVENTS_RANGE)
    try:
        after = svc.decode_cursor(cursor) if cursor else None
    except ValueError:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "invalid cursor") from None

    async with pool.connection() as conn:
        rows, next_cursor = await svc.list_events(
            conn, tenant.id, start, end, metric, limit, after
        )
    return EventPage(
        events=[
            EventOut(
                event_id=r[0], metric=r[1], quantity=r[2],
                timestamp=r[3], received_at=r[4], properties=r[5],
            )
            for r in rows
        ],
        next_cursor=next_cursor,
    )
