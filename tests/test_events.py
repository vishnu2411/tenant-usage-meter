import uuid
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from httpx import AsyncClient

from app.config import get_settings
from tests.conftest import ADMIN_HEADERS


def event(**overrides) -> dict:
    e = {
        "event_id": str(uuid.uuid4()),
        "metric": "api_calls",
        "quantity": 1,
        "timestamp": datetime.now(UTC).isoformat(),
    }
    e.update(overrides)
    return e


async def new_tenant(client: AsyncClient) -> tuple[int, dict]:
    body = (await client.post("/v1/tenants", json={"name": "t"}, headers=ADMIN_HEADERS)).json()
    return body["id"], {"X-API-Key": body["api_key"]}


def db_rows(sql: str, *params) -> list[tuple]:
    with psycopg.connect(get_settings().database_url) as conn:
        return conn.execute(sql, params).fetchall()


def hourly_totals(tenant_id: int) -> list[tuple]:
    """Per metric and hour: rolled-up totals plus not-yet-rolled-up deltas."""
    return db_rows(
        "SELECT m.name, s.hour, sum(s.quantity)::bigint, sum(s.events)::bigint FROM ("
        "  SELECT metric_id, hour, quantity, events FROM usage_hourly WHERE tenant_id = %s"
        "  UNION ALL"
        "  SELECT metric_id, hour, quantity, events FROM usage_hourly_delta WHERE tenant_id = %s"
        ") s JOIN metrics m ON m.id = s.metric_id GROUP BY 1, 2 ORDER BY 1, 2",
        tenant_id,
        tenant_id,
    )


async def test_ingest_stores_events_and_hourly_deltas(client: AsyncClient) -> None:
    tid, headers = await new_tenant(client)
    hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
    batch = [
        event(quantity=3, timestamp=(hour + timedelta(minutes=1)).isoformat()),
        event(quantity=4, timestamp=(hour + timedelta(minutes=59)).isoformat()),
        event(metric="storage_bytes", quantity=100, timestamp=hour.isoformat(),
              properties={"region": "eu"}),
    ]
    resp = await client.post("/v1/events", json={"events": batch}, headers=headers)
    assert resp.status_code == 202
    assert resp.json() == {"accepted": 3, "duplicates": 0}

    assert db_rows("SELECT count(*) FROM usage_events WHERE tenant_id = %s", tid) == [(3,)]
    assert hourly_totals(tid) == [("api_calls", hour, 7, 2), ("storage_bytes", hour, 100, 1)]


async def test_retried_batch_is_not_counted_twice(client: AsyncClient) -> None:
    tid, headers = await new_tenant(client)
    batch = {"events": [event(quantity=5), event(quantity=6)]}
    first = await client.post("/v1/events", json=batch, headers=headers)
    retry = await client.post("/v1/events", json=batch, headers=headers)
    assert first.json() == {"accepted": 2, "duplicates": 0}
    assert retry.json() == {"accepted": 0, "duplicates": 2}
    assert [(q, n) for _, _, q, n in hourly_totals(tid)] == [(11, 2)]


async def test_duplicate_inside_one_batch_is_stored_once(client: AsyncClient) -> None:
    _, headers = await new_tenant(client)
    e = event()
    resp = await client.post("/v1/events", json={"events": [e, e]}, headers=headers)
    assert resp.json() == {"accepted": 1, "duplicates": 1}


async def test_same_event_id_for_two_tenants_is_two_events(client: AsyncClient) -> None:
    _, headers_a = await new_tenant(client)
    _, headers_b = await new_tenant(client)
    e = event()
    a = await client.post("/v1/events", json={"events": [e]}, headers=headers_a)
    b = await client.post("/v1/events", json={"events": [e]}, headers=headers_b)
    assert a.json()["accepted"] == b.json()["accepted"] == 1


async def test_metric_ids_are_per_tenant(client: AsyncClient) -> None:
    tid_a, headers_a = await new_tenant(client)
    tid_b, headers_b = await new_tenant(client)
    await client.post("/v1/events", json={"events": [event()]}, headers=headers_a)
    await client.post("/v1/events", json={"events": [event()]}, headers=headers_b)
    ids = db_rows(
        "SELECT tenant_id, id FROM metrics WHERE tenant_id IN (%s, %s) AND name = 'api_calls'",
        tid_a, tid_b,
    )
    assert len({metric_id for _, metric_id in ids}) == 2


@pytest.mark.parametrize(
    "bad",
    [
        {"quantity": -1},
        {"metric": "API Calls"},
        {"timestamp": "2026-01-01T00:00:00"},  # no time zone
        {"timestamp": (datetime.now(UTC) + timedelta(hours=1)).isoformat()},
        {"timestamp": (datetime.now(UTC) - timedelta(days=40)).isoformat()},
        {"properties": {"blob": "x" * 2000}},
        {"event_id": "not-a-uuid"},
    ],
)
async def test_invalid_event_rejects_whole_batch(client: AsyncClient, bad: dict) -> None:
    tid, headers = await new_tenant(client)
    resp = await client.post("/v1/events", json={"events": [event(), event(**bad)]}, headers=headers)
    assert resp.status_code == 422
    assert db_rows("SELECT count(*) FROM usage_events WHERE tenant_id = %s", tid) == [(0,)]


async def test_batch_size_limits(client: AsyncClient) -> None:
    _, headers = await new_tenant(client)
    empty = await client.post("/v1/events", json={"events": []}, headers=headers)
    too_big = await client.post(
        "/v1/events", json={"events": [event() for _ in range(1001)]}, headers=headers
    )
    full = await client.post(
        "/v1/events", json={"events": [event() for _ in range(1000)]}, headers=headers
    )
    assert empty.status_code == too_big.status_code == 422
    assert full.json() == {"accepted": 1000, "duplicates": 0}


async def test_ingest_requires_api_key(client: AsyncClient) -> None:
    resp = await client.post("/v1/events", json={"events": [event()]})
    assert resp.status_code == 401
