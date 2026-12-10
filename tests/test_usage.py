from datetime import UTC, datetime, timedelta

import psycopg
from httpx import AsyncClient

from app.config import get_settings
from app.services.rollup import rollup_all
from tests.test_events import event, new_tenant


def iso(t: datetime) -> str:
    return t.astimezone(UTC).isoformat().replace("+00:00", "Z")


# Two days ago at 23:00 UTC, so "next day" is still in the past.
D = (datetime.now(UTC) - timedelta(days=2)).replace(hour=23, minute=0, second=0, microsecond=0)


async def ingest(client: AsyncClient, headers: dict, events: list[dict]) -> None:
    resp = await client.post("/v1/events", json={"events": events}, headers=headers)
    assert resp.status_code == 202, resp.text


async def rollup() -> None:
    async with await psycopg.AsyncConnection.connect(
        get_settings().database_url, autocommit=True
    ) as conn:
        await rollup_all(conn)


async def seeded_tenant(client: AsyncClient) -> dict:
    """api_calls: 5 at D 23:10Z and 7 at D+1 01:20Z; storage_bytes: 100 at D 23:30Z.
    Half is rolled up, half is still pending in deltas."""
    _, headers = await new_tenant(client)
    await ingest(client, headers, [
        event(quantity=2, timestamp=iso(D + timedelta(minutes=10))),
        event(quantity=3, timestamp=iso(D + timedelta(minutes=10))),
        event(metric="storage_bytes", quantity=100, timestamp=iso(D + timedelta(minutes=30))),
    ])
    await rollup()
    await ingest(client, headers, [event(quantity=7, timestamp=iso(D + timedelta(hours=2, minutes=20)))])
    return headers


async def get_usage(client: AsyncClient, headers: dict, **params) -> dict:
    params.setdefault("from", iso(D - timedelta(days=1)))
    params.setdefault("to", iso(D + timedelta(days=2)))
    resp = await client.get("/v1/usage", params=params, headers=headers)
    assert resp.status_code == 200, resp.text
    return resp.json()


def series(body: dict, metric: str) -> list[tuple[str, int, int]]:
    m = next(m for m in body["metrics"] if m["metric"] == metric)
    return [(b["start"], b["quantity"], b["events"]) for b in m["buckets"]]


async def test_daily_usage_utc_includes_rolled_up_and_pending(client: AsyncClient) -> None:
    headers = await seeded_tenant(client)
    body = await get_usage(client, headers, granularity="day")
    day1 = D.replace(hour=0)
    assert series(body, "api_calls") == [
        (iso(day1), 5, 2),
        (iso(day1 + timedelta(days=1)), 7, 1),
    ]
    totals = {m["metric"]: m["total"] for m in body["metrics"]}
    assert totals == {
        "api_calls": {"quantity": 12, "events": 3},
        "storage_bytes": {"quantity": 100, "events": 1},
    }


async def test_hourly_usage(client: AsyncClient) -> None:
    headers = await seeded_tenant(client)
    body = await get_usage(client, headers, granularity="hour", metric="api_calls")
    assert [m["metric"] for m in body["metrics"]] == ["api_calls"]
    assert series(body, "api_calls") == [
        (iso(D), 5, 2),
        (iso(D + timedelta(hours=2)), 7, 1),
    ]


async def test_day_boundaries_follow_requested_time_zone(client: AsyncClient) -> None:
    headers = await seeded_tenant(client)
    # In Tokyo (UTC+9) 23:10Z and 01:20Z the next day are both on the same local day.
    body = await get_usage(client, headers, granularity="day", tz="Asia/Tokyo", metric="api_calls")
    tokyo_midnight = (D + timedelta(hours=9)).replace(hour=0) - timedelta(hours=9)
    assert series(body, "api_calls") == [(iso(tokyo_midnight), 12, 3)]


async def test_month_granularity(client: AsyncClient) -> None:
    headers = await seeded_tenant(client)
    body = await get_usage(client, headers, granularity="month", metric="storage_bytes")
    assert [(q, n) for _, q, n in series(body, "storage_bytes")] == [(100, 1)]


async def test_unknown_metric_returns_no_series(client: AsyncClient) -> None:
    headers = await seeded_tenant(client)
    body = await get_usage(client, headers, metric="never_sent")
    assert body["metrics"] == []


async def test_range_is_widened_to_whole_hours(client: AsyncClient) -> None:
    headers = await seeded_tenant(client)
    body = await get_usage(
        client, headers, granularity="hour",
        **{"from": iso(D + timedelta(minutes=15)), "to": iso(D + timedelta(minutes=45))},
    )
    assert body["from"] == iso(D) and body["to"] == iso(D + timedelta(hours=1))


async def test_tenants_only_see_their_own_usage_and_events(client: AsyncClient) -> None:
    await seeded_tenant(client)
    _, other = await new_tenant(client)
    assert (await get_usage(client, other))["metrics"] == []
    resp = await client.get(
        "/v1/events", params={"from": iso(D - timedelta(days=1)), "to": iso(D + timedelta(days=2))},
        headers=other,
    )
    assert resp.json() == {"events": [], "next_cursor": None}


async def test_usage_validation(client: AsyncClient) -> None:
    _, headers = await new_tenant(client)
    now = datetime.now(UTC)
    bad = [
        {"from": iso(now), "to": iso(now - timedelta(hours=1))},
        {"from": iso(now - timedelta(days=32)), "to": iso(now), "granularity": "hour"},
        {"from": iso(now - timedelta(days=401)), "to": iso(now)},
        {"from": iso(now - timedelta(days=1)), "to": iso(now), "tz": "Mars/Olympus"},
        {"from": "2026-12-01T00:00:00", "to": iso(now)},
        {"from": iso(now - timedelta(days=1)), "to": iso(now), "granularity": "week"},
    ]
    for params in bad:
        resp = await client.get("/v1/usage", params=params, headers=headers)
        assert resp.status_code == 422, params


async def test_event_pages_cover_everything_once_in_order(client: AsyncClient) -> None:
    _, headers = await new_tenant(client)
    # 25 events; groups of 5 share a timestamp, so the cursor must break ties.
    batch = [
        event(metric="api_calls" if i % 2 else "compute_ms", quantity=i,
              timestamp=iso(D + timedelta(minutes=i // 5)))
        for i in range(25)
    ]
    await ingest(client, headers, batch)

    params = {"from": iso(D), "to": iso(D + timedelta(hours=1)), "limit": 7}
    seen, cursor, pages = [], None, 0
    while True:
        resp = await client.get(
            "/v1/events", params={**params, **({"cursor": cursor} if cursor else {})},
            headers=headers,
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        seen += body["events"]
        pages += 1
        cursor = body["next_cursor"]
        if cursor is None:
            break

    assert pages == 4  # 7 + 7 + 7 + 4
    assert sorted(e["event_id"] for e in seen) == sorted(e["event_id"] for e in batch)
    keys = [(e["timestamp"], e["event_id"]) for e in seen]
    assert keys == sorted(keys)

    only_api = await client.get(
        "/v1/events", params={**params, "limit": 100, "metric": "api_calls"}, headers=headers
    )
    assert {e["metric"] for e in only_api.json()["events"]} == {"api_calls"}
    assert len(only_api.json()["events"]) == 12


async def test_events_validation(client: AsyncClient) -> None:
    _, headers = await new_tenant(client)
    now = datetime.now(UTC)
    ok_range = {"from": iso(now - timedelta(days=1)), "to": iso(now)}
    bad_cursor = await client.get(
        "/v1/events", params={**ok_range, "cursor": "not-a-cursor"}, headers=headers
    )
    assert bad_cursor.status_code == 400
    too_long = await client.get(
        "/v1/events", params={"from": iso(now - timedelta(days=32)), "to": iso(now)},
        headers=headers,
    )
    assert too_long.status_code == 422
    too_many = await client.get("/v1/events", params={**ok_range, "limit": 1001}, headers=headers)
    assert too_many.status_code == 422
    assert (await client.get("/v1/events", params=ok_range)).status_code == 401
