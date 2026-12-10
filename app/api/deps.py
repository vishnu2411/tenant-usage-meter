"""Authentication dependencies shared by all routes."""

import hmac
from typing import Annotated

from fastapi import Depends, HTTPException, Request, Security, status
from fastapi.security import APIKeyHeader
from psycopg_pool import AsyncConnectionPool

from app.config import Settings, get_settings
from app.db import get_pool
from app.security import KeyCache, Tenant, hash_api_key
from app.services.tenants import find_tenant_by_key_hash

# auto_error=False so a missing header gives our own 401, not FastAPI's 403.
tenant_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)
admin_key_header = APIKeyHeader(name="X-Admin-Key", auto_error=False)

UNAUTHORIZED = HTTPException(
    status_code=status.HTTP_401_UNAUTHORIZED,
    detail="Missing or invalid API key",
    headers={"WWW-Authenticate": "ApiKey"},
)


def get_key_cache(request: Request) -> KeyCache:
    return request.app.state.key_cache


async def get_tenant(
    api_key: Annotated[str | None, Security(tenant_key_header)],
    pool: Annotated[AsyncConnectionPool, Depends(get_pool)],
    cache: Annotated[KeyCache, Depends(get_key_cache)],
) -> Tenant:
    """Resolve the calling tenant from X-API-Key. The only source of tenant_id."""
    if not api_key:
        raise UNAUTHORIZED
    key_hash = hash_api_key(api_key)
    hit, tenant = cache.get(key_hash)
    if not hit:
        async with pool.connection() as conn:
            tenant = await find_tenant_by_key_hash(conn, key_hash)
        cache.put(key_hash, tenant)
    if tenant is None:
        raise UNAUTHORIZED
    return tenant


def require_admin(
    admin_key: Annotated[str | None, Security(admin_key_header)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> None:
    expected = settings.admin_api_key.get_secret_value()
    # Constant-time comparison so response timing doesn't leak the key.
    if not admin_key or not hmac.compare_digest(admin_key.encode(), expected.encode()):
        raise UNAUTHORIZED


CurrentTenant = Annotated[Tenant, Depends(get_tenant)]
