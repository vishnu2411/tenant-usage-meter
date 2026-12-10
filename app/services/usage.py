"""Read queries: aggregated usage and raw event listing. Every query is
filtered by tenant_id first, which is also the leading column of every index."""

import base64
import json
from datetime import datetime
from uuid import UUID

from psycopg import AsyncConnection

# Rolled-up totals plus deltas the worker hasn't merged yet, so results are
# exact and current. Cost depends on the number of hours in the range, not on
# how many events the tenant has.
# - The tenant's metric ids are computed once (an InitPlan) and used as an
#   index condition, so usage_hourly is read by its covering primary key
#   (tenant_id, metric_id, hour) INCLUDE (quantity, events): index-only.
# - Aggregation happens before metric names are joined back, so the union is
#   scanned once, not once per metric.
_USAGE_SQL = """
WITH wanted AS MATERIALIZED (
    SELECT id, name FROM metrics
    WHERE tenant_id = %(tenant_id)s AND (%(metric)s::text IS NULL OR name = %(metric)s::text)
),
agg AS (
    SELECT metric_id, date_trunc(%(granularity)s, hour, %(tz)s) AS bucket,
           sum(quantity)::bigint AS quantity, sum(events)::bigint AS events
    FROM (
        SELECT metric_id, hour, quantity, events FROM usage_hourly
        WHERE tenant_id = %(tenant_id)s AND metric_id = ANY(ARRAY(SELECT id FROM wanted))
          AND hour >= %(start)s AND hour < %(end)s
        UNION ALL
        SELECT metric_id, hour, quantity, events FROM usage_hourly_delta
        WHERE tenant_id = %(tenant_id)s AND metric_id = ANY(ARRAY(SELECT id FROM wanted))
          AND hour >= %(start)s AND hour < %(end)s
    ) s
    GROUP BY 1, 2
)
SELECT w.name, a.bucket, a.quantity, a.events
FROM agg a JOIN wanted w ON w.id = a.metric_id
ORDER BY w.name, a.bucket
"""

async def usage(
    conn: AsyncConnection,
    tenant_id: int,
    start: datetime,
    end: datetime,
    granularity: str,
    tz: str,
    metric: str | None,
) -> list[tuple[str, datetime, int, int]]:
    cur = await conn.execute(
        _USAGE_SQL,
        {
            "tenant_id": tenant_id,
            "metric": metric,
            "granularity": granularity,
            "tz": tz,
            "start": start,
            "end": end,
        },
    )
    return await cur.fetchall()


# Keyset pagination on (occurred_at, event_id). The plain `occurred_at >=`
# bound lets Postgres seek straight to the cursor in the
# (tenant_id, occurred_at) index; the row comparison breaks ties. Partition
# pruning skips months outside [start, end).
# The optional filters are added as text rather than `param IS NULL OR ...`,
# so a cached generic plan can never fall back to scanning past them.
_EVENTS_SQL = """
SELECT e.event_id, m.name, e.quantity, e.occurred_at, e.received_at, e.properties
FROM usage_events e
JOIN metrics m ON m.id = e.metric_id
WHERE e.tenant_id = %(tenant_id)s
  AND e.occurred_at >= %(start)s AND e.occurred_at < %(end)s
  {metric_filter}
  {cursor_filter}
ORDER BY e.occurred_at, e.event_id
LIMIT %(limit)s
"""
_METRIC_FILTER = (
    "AND e.metric_id = (SELECT id FROM metrics"
    " WHERE tenant_id = %(tenant_id)s AND name = %(metric)s)"
)
_CURSOR_FILTER = (
    "AND e.occurred_at >= %(after_ts)s"
    " AND (e.occurred_at, e.event_id) > (%(after_ts)s, %(after_id)s)"
)
_EVENTS_QUERIES = {
    (has_metric, has_cursor): _EVENTS_SQL.format(
        metric_filter=_METRIC_FILTER if has_metric else "",
        cursor_filter=_CURSOR_FILTER if has_cursor else "",
    )
    for has_metric in (False, True)
    for has_cursor in (False, True)
}

def encode_cursor(ts: datetime, event_id: UUID) -> str:
    raw = json.dumps([ts.isoformat(), str(event_id)]).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    """Raises ValueError for anything that isn't a cursor we produced."""
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        ts, event_id = json.loads(raw)
        return datetime.fromisoformat(ts), UUID(event_id)
    except (ValueError, TypeError) as exc:  # bad base64, JSON, shape, date or UUID
        raise ValueError("invalid cursor") from exc


async def list_events(
    conn: AsyncConnection,
    tenant_id: int,
    start: datetime,
    end: datetime,
    metric: str | None,
    limit: int,
    after: tuple[datetime, UUID] | None,
) -> tuple[list[tuple], str | None]:
    """One page of events, plus the cursor for the next page (None at the end)."""
    cur = await conn.execute(
        _EVENTS_QUERIES[(metric is not None, after is not None)],
        {
            "tenant_id": tenant_id,
            "start": start,
            "end": end,
            "metric": metric,
            "after_ts": after[0] if after else None,
            "after_id": after[1] if after else None,
            "limit": limit + 1,  # one extra row tells us whether another page exists
        },
    )
    rows = await cur.fetchall()
    if len(rows) <= limit:
        return rows, None
    rows = rows[:limit]
    last = rows[-1]
    return rows, encode_cursor(last[3], last[0])
