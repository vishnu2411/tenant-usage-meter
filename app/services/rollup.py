"""Merge usage_hourly_delta into usage_hourly.

Exactly-once without watermarks: deleting deltas and adding them to the
totals happen in one transaction, so a crash does both or neither. Rows a
concurrent writer hasn't committed yet are invisible to the DELETE and are
simply picked up on a later run.

Safe even if two processes run it at once: a delta row can only be deleted
(and so counted) by one transaction. The advisory lock in the worker is for
efficiency, not correctness.
"""

from psycopg import AsyncConnection

# Bounded per transaction so one run never holds locks or builds WAL for too long.
_ROLLUP_SQL = """
WITH moved AS (
    DELETE FROM usage_hourly_delta
    WHERE ctid = ANY(ARRAY(SELECT ctid FROM usage_hourly_delta LIMIT %(limit)s))
    RETURNING tenant_id, metric_id, hour, quantity, events
),
merged AS (
    INSERT INTO usage_hourly AS h (tenant_id, metric_id, hour, quantity, events)
    SELECT tenant_id, metric_id, hour, sum(quantity), sum(events)
    FROM moved
    GROUP BY tenant_id, metric_id, hour
    ON CONFLICT (tenant_id, metric_id, hour) DO UPDATE
        SET quantity = h.quantity + EXCLUDED.quantity,
            events   = h.events   + EXCLUDED.events
)
SELECT count(*) FROM moved
"""


async def rollup_once(conn: AsyncConnection, limit: int = 50_000) -> int:
    """Run one bounded rollup transaction. Returns how many delta rows it merged."""
    async with conn.transaction():
        cur = await conn.execute(_ROLLUP_SQL, {"limit": limit})
        row = await cur.fetchone()
    return row[0]


async def rollup_all(conn: AsyncConnection, limit: int = 50_000) -> int:
    """Drain the delta table in bounded transactions. Returns rows merged."""
    total = 0
    while True:
        moved = await rollup_once(conn, limit)
        total += moved
        if moved < limit:
            return total


async def ensure_partitions(conn: AsyncConnection, months_ahead: int = 3) -> None:
    """Keep monthly partitions created ahead of time, so inserts never hit the default."""
    async with conn.transaction():
        await conn.execute("SELECT ensure_usage_events_partitions(0, %s)", (months_ahead,))
