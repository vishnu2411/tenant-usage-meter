"""Tenant and API key queries."""

from datetime import datetime

from psycopg import AsyncConnection

from app.security import Tenant, generate_api_key, hash_api_key


async def create_tenant(conn: AsyncConnection, name: str) -> tuple[int, datetime, str]:
    """Create a tenant and its first API key in one transaction.

    Returns (tenant_id, created_at, plain_api_key). The plain key is never stored.
    """
    key = generate_api_key()
    async with conn.transaction():
        cur = await conn.execute(
            "INSERT INTO tenants (name) VALUES (%s) RETURNING id, created_at", (name,)
        )
        tenant_id, created_at = await cur.fetchone()
        await conn.execute(
            "INSERT INTO api_keys (key_hash, tenant_id) VALUES (%s, %s)",
            (hash_api_key(key), tenant_id),
        )
    return tenant_id, created_at, key


async def issue_api_key(conn: AsyncConnection, tenant_id: int) -> str | None:
    """Add another key for an existing tenant (for rotation). None if no such tenant."""
    key = generate_api_key()
    cur = await conn.execute(
        "INSERT INTO api_keys (key_hash, tenant_id) SELECT %s, id FROM tenants WHERE id = %s",
        (hash_api_key(key), tenant_id),
    )
    return key if cur.rowcount == 1 else None


async def revoke_api_key(conn: AsyncConnection, tenant_id: int, key: str) -> bool:
    """Revoke one of a tenant's keys. True if a live key was revoked."""
    cur = await conn.execute(
        "UPDATE api_keys SET revoked_at = now()"
        " WHERE key_hash = %s AND tenant_id = %s AND revoked_at IS NULL",
        (hash_api_key(key), tenant_id),
    )
    return cur.rowcount == 1


async def find_tenant_by_key_hash(conn: AsyncConnection, key_hash: bytes) -> Tenant | None:
    cur = await conn.execute(
        "SELECT tenant_id FROM api_keys WHERE key_hash = %s AND revoked_at IS NULL",
        (key_hash,),
    )
    row = await cur.fetchone()
    return Tenant(id=row[0]) if row else None
