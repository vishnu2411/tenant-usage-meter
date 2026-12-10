import asyncio
from datetime import UTC, datetime, timedelta

import psycopg
from httpx import AsyncClient

from app.config import get_settings
from app.services.rollup import rollup_all
from app.worker import ROLLUP_LOCK_ID, RollupWorker
from tests.test_events import db_rows, event, hourly_totals, new_tenant


async def connect() -> psycopg.AsyncConnection:
    return await psycopg.AsyncConnection.connect(get_settings().database_url, autocommit=True)


def raw_totals(tenant_id: int) -> list[tuple]:
    """Ground truth computed from raw events, same shape as hourly_totals."""
    return db_rows(
        "SELECT m.name, date_trunc('hour', e.occurred_at, 'UTC'), sum(e.quantity)::bigint,"
        " count(*)::bigint FROM usage_events e JOIN metrics m ON m.id = e.metric_id"
        " WHERE e.tenant_id = %s GROUP BY 1, 2 ORDER BY 1, 2",
        tenant_id,
    )


def pending_deltas(tenant_id: int) -> int:
    return db_rows("SELECT count(*) FROM usage_hourly_delta WHERE tenant_id = %s", tenant_id)[0][0]


async def test_rollup_moves_deltas_into_hourly_totals(client: AsyncClient) -> None:
    tid, headers = await new_tenant(client)
    now = datetime.now(UTC)
    for _ in range(3):  # three requests -> three delta rows for the same hour
        batch = [event(quantity=2, timestamp=now.isoformat()) for _ in range(5)]
        await client.post("/v1/events", json={"events": batch}, headers=headers)
    before = hourly_totals(tid)

    async with await connect() as conn:
        await rollup_all(conn)
        await rollup_all(conn)  # a second run with nothing pending changes nothing

    assert pending_deltas(tid) == 0
    assert hourly_totals(tid) == before == raw_totals(tid)
    rows = db_rows("SELECT quantity, events FROM usage_hourly WHERE tenant_id = %s", tid)
    assert rows == [(30, 15)]  # merged into a single hourly row


async def test_rollup_in_small_batches_matches_raw_events(client: AsyncClient) -> None:
    tid, headers = await new_tenant(client)
    base = datetime.now(UTC) - timedelta(hours=10)
    for i in range(10):
        batch = [
            event(metric=m, quantity=i + 1, timestamp=(base + timedelta(hours=h)).isoformat())
            for m in ("api_calls", "compute_ms")
            for h in range(5)
        ]
        await client.post("/v1/events", json={"events": batch}, headers=headers)

    async with await connect() as conn:
        await rollup_all(conn, limit=7)  # many tiny transactions

    assert pending_deltas(tid) == 0
    assert hourly_totals(tid) == raw_totals(tid)


async def test_concurrent_ingest_and_rollups_never_lose_or_double_count(
    client: AsyncClient,
) -> None:
    tid, headers = await new_tenant(client)
    now = datetime.now(UTC)
    stop = asyncio.Event()

    async def roller() -> None:
        # Two concurrent rollers on purpose: correctness must not depend on the lock.
        async with await connect() as conn:
            while not stop.is_set():
                await rollup_all(conn, limit=50)
                await asyncio.sleep(0)

    async def writer(n: int) -> None:
        for _ in range(n):
            batch = [
                event(quantity=3, timestamp=(now - timedelta(minutes=k * 20)).isoformat())
                for k in range(10)
            ]
            resp = await client.post("/v1/events", json={"events": batch}, headers=headers)
            assert resp.status_code == 202

    rollers = [asyncio.create_task(roller()) for _ in range(2)]
    await asyncio.gather(*(writer(20) for _ in range(8)))
    stop.set()
    await asyncio.gather(*rollers)
    async with await connect() as conn:
        await rollup_all(conn)

    assert pending_deltas(tid) == 0
    assert hourly_totals(tid) == raw_totals(tid)
    assert sum(n for *_, n in raw_totals(tid)) == 8 * 20 * 10


async def test_only_one_worker_leads() -> None:
    url = get_settings().database_url
    async with await connect() as holder:
        # Take the leader lock ourselves, unless a running Docker app already
        # leads. Never block on it: a live leader holds it indefinitely.
        cur = await holder.execute("SELECT pg_try_advisory_lock(%s)", (ROLLUP_LOCK_ID,))
        we_hold_it = (await cur.fetchone())[0]

        follower = RollupWorker(url, interval_s=0.05, standby_poll_s=0.05)
        follower.start()
        try:
            await asyncio.sleep(0.5)
            assert not follower.is_leader  # someone else holds the lock
            if not we_hold_it:
                return  # the Docker app leads; the takeover check needs it stopped
            await holder.execute("SELECT pg_advisory_unlock(%s)", (ROLLUP_LOCK_ID,))

            for _ in range(40):  # once the lock is free, the follower takes over
                if follower.is_leader:
                    break
                await asyncio.sleep(0.05)
            assert follower.is_leader
        finally:
            await follower.stop()
