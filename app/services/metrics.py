"""Resolve metric names to ids, creating unknown names on first use."""

from psycopg import AsyncConnection

# Inserts the names that don't exist yet and returns the ids of all of them.
# The SELECT can't see rows inserted by the CTE in the same statement, so
# together they return each name once.
_RESOLVE_SQL = """
WITH new AS (
    INSERT INTO metrics (tenant_id, name)
    SELECT %(tenant_id)s, unnest(%(names)s::text[])
    ON CONFLICT (tenant_id, name) DO NOTHING
    RETURNING name, id
)
SELECT name, id FROM new
UNION ALL
SELECT name, id FROM metrics WHERE tenant_id = %(tenant_id)s AND name = ANY(%(names)s::text[])
"""


class MetricCache:
    """Per-worker map of (tenant_id, metric name) -> metric id.

    Metric ids never change once created, so entries never go stale and need
    no TTL. Bounded: cleared when full, and refilled with one query per batch.
    """

    def __init__(self, max_size: int = 200_000):
        self._max_size = max_size
        self._ids: dict[tuple[int, str], int] = {}

    async def resolve(
        self, conn: AsyncConnection, tenant_id: int, names: set[str]
    ) -> dict[str, int]:
        found = {n: i for n in names if (i := self._ids.get((tenant_id, n))) is not None}
        missing = names - found.keys()
        # Two passes: if another request created a name concurrently, our
        # statement's snapshot can miss it once; the second pass sees it.
        for _ in range(2):
            if not missing:
                break
            cur = await conn.execute(_RESOLVE_SQL, {"tenant_id": tenant_id, "names": list(missing)})
            for name, metric_id in await cur.fetchall():
                found[name] = metric_id
            missing = names - found.keys()
        if missing:
            raise RuntimeError(f"could not resolve metrics: {sorted(missing)}")

        if len(self._ids) + len(found) > self._max_size:
            self._ids.clear()
        for name, metric_id in found.items():
            self._ids[(tenant_id, name)] = metric_id
        return found
