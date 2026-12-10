"""Event ingestion: one SQL statement per batch."""

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from app.schemas.events import EventIn

# One round trip, one transaction:
#  1. unnest the column arrays into rows,
#  2. insert them, skipping event_ids already stored (idempotent retries),
#  3. pre-aggregate only the rows actually inserted, per metric and UTC hour,
#     and append them to usage_hourly_delta (never UPDATE, so no lock contention),
#  4. return how many rows were new.
_INGEST_SQL = """
WITH input AS (
    SELECT * FROM unnest(
        %(event_ids)s::uuid[], %(metric_ids)s::integer[], %(quantities)s::bigint[],
        %(occurred_at)s::timestamptz[], %(properties)s::jsonb[]
    ) AS t(event_id, metric_id, quantity, occurred_at, properties)
),
inserted AS (
    INSERT INTO usage_events (tenant_id, event_id, metric_id, quantity, occurred_at, properties)
    SELECT %(tenant_id)s, event_id, metric_id, quantity, occurred_at, properties FROM input
    ON CONFLICT DO NOTHING
    RETURNING metric_id, occurred_at, quantity
),
delta AS (
    INSERT INTO usage_hourly_delta (tenant_id, metric_id, hour, quantity, events)
    SELECT %(tenant_id)s, metric_id, date_trunc('hour', occurred_at, 'UTC'), sum(quantity), count(*)
    FROM inserted
    GROUP BY metric_id, date_trunc('hour', occurred_at, 'UTC')
)
SELECT count(*) FROM inserted
"""


async def ingest(
    conn: AsyncConnection, tenant_id: int, events: list[EventIn], metric_ids: dict[str, int]
) -> int:
    """Store a batch for one tenant. Returns the number of new events."""
    params = {
        "tenant_id": tenant_id,
        "event_ids": [e.event_id for e in events],
        "metric_ids": [metric_ids[e.metric] for e in events],
        "quantities": [e.quantity for e in events],
        "occurred_at": [e.timestamp for e in events],
        "properties": [Jsonb(e.properties) if e.properties is not None else None for e in events],
    }
    cur = await conn.execute(_INGEST_SQL, params)
    row = await cur.fetchone()
    return row[0]
