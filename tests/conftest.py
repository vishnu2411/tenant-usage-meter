"""Shared fixtures. Integration tests need Postgres: `docker compose up -d db`
then `python -m app.migrate` (DATABASE_URL defaults to localhost)."""

import asyncio
import os
import sys
from collections.abc import AsyncIterator

import pytest
from httpx import ASGITransport, AsyncClient

os.environ.setdefault("ADMIN_API_KEY", "test-admin-key-0123456789")
# Tests run rollups explicitly. (If the Docker app is running, its worker may
# also drain deltas; tests therefore check delta + hourly totals together.)
os.environ.setdefault("ROLLUP_ENABLED", "false")

# psycopg's async driver needs a selector event loop; Windows defaults to proactor.
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from app.main import app  # imported after ADMIN_API_KEY is set

ADMIN_HEADERS = {"X-Admin-Key": os.environ["ADMIN_API_KEY"]}


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            yield c


@pytest.fixture
async def tenant_key(client: AsyncClient) -> str:
    resp = await client.post("/v1/tenants", json={"name": "test tenant"}, headers=ADMIN_HEADERS)
    assert resp.status_code == 201
    return resp.json()["api_key"]
