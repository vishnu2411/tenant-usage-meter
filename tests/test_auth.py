from httpx import AsyncClient

from app.security import KeyCache, Tenant, generate_api_key, hash_api_key
from tests.conftest import ADMIN_HEADERS


def test_generated_keys_are_unique_prefixed_and_hash_to_32_bytes() -> None:
    keys = {generate_api_key() for _ in range(1000)}
    assert len(keys) == 1000
    assert all(k.startswith("tum_") and len(k) > 40 for k in keys)
    assert len(hash_api_key(next(iter(keys)))) == 32


def test_key_cache_hits_misses_and_negative_entries() -> None:
    cache = KeyCache(ttl_s=60, negative_ttl_s=60)
    assert cache.get(b"a") == (False, None)
    cache.put(b"a", Tenant(id=7))
    cache.put(b"b", None)
    assert cache.get(b"a") == (True, Tenant(id=7))
    assert cache.get(b"b") == (True, None)


async def test_admin_endpoints_require_admin_key(client: AsyncClient) -> None:
    for headers in ({}, {"X-Admin-Key": "wrong-wrong-wrong-wrong"}):
        resp = await client.post("/v1/tenants", json={"name": "x"}, headers=headers)
        assert resp.status_code == 401


async def test_create_tenant_returns_working_key(client: AsyncClient, tenant_key: str) -> None:
    resp = await client.get("/v1/me", headers={"X-API-Key": tenant_key})
    assert resp.status_code == 200
    assert resp.json()["tenant_id"] > 0


async def test_missing_or_unknown_key_is_401(client: AsyncClient) -> None:
    assert (await client.get("/v1/me")).status_code == 401
    resp = await client.get("/v1/me", headers={"X-API-Key": generate_api_key()})
    assert resp.status_code == 401


async def test_each_key_resolves_to_its_own_tenant(client: AsyncClient) -> None:
    a = (await client.post("/v1/tenants", json={"name": "a"}, headers=ADMIN_HEADERS)).json()
    b = (await client.post("/v1/tenants", json={"name": "b"}, headers=ADMIN_HEADERS)).json()
    me_a = await client.get("/v1/me", headers={"X-API-Key": a["api_key"]})
    me_b = await client.get("/v1/me", headers={"X-API-Key": b["api_key"]})
    assert me_a.json()["tenant_id"] == a["id"]
    assert me_b.json()["tenant_id"] == b["id"]


async def test_issue_and_revoke_keys(client: AsyncClient) -> None:
    created = (await client.post("/v1/tenants", json={"name": "r"}, headers=ADMIN_HEADERS)).json()
    tid = created["id"]

    issued = await client.post(f"/v1/tenants/{tid}/api-keys", headers=ADMIN_HEADERS)
    assert issued.status_code == 201
    second = issued.json()["api_key"]
    assert (await client.get("/v1/me", headers={"X-API-Key": second})).json()["tenant_id"] == tid

    # Revoke a key that has never been used, so it isn't cached in this process.
    unused = (await client.post(f"/v1/tenants/{tid}/api-keys", headers=ADMIN_HEADERS)).json()
    revoke = await client.post(
        f"/v1/tenants/{tid}/api-keys/revoke",
        json={"api_key": unused["api_key"]},
        headers=ADMIN_HEADERS,
    )
    assert revoke.status_code == 204
    resp = await client.get("/v1/me", headers={"X-API-Key": unused["api_key"]})
    assert resp.status_code == 401

    missing = await client.post("/v1/tenants/999999999/api-keys", headers=ADMIN_HEADERS)
    assert missing.status_code == 404
