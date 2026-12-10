"""Tenant management (admin only) and tenant self-identification."""

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from psycopg_pool import AsyncConnectionPool

from app.api.deps import CurrentTenant, require_admin
from app.db import get_pool
from app.schemas.tenants import ApiKeyIssued, ApiKeyRevoke, Me, TenantCreate, TenantCreated
from app.services import tenants as svc

Pool = Annotated[AsyncConnectionPool, Depends(get_pool)]

admin = APIRouter(prefix="/v1/tenants", tags=["admin"], dependencies=[Depends(require_admin)])
router = APIRouter(prefix="/v1", tags=["tenant"])


@admin.post("", status_code=status.HTTP_201_CREATED)
async def create_tenant(body: TenantCreate, pool: Pool) -> TenantCreated:
    async with pool.connection() as conn:
        tenant_id, created_at, key = await svc.create_tenant(conn, body.name)
    return TenantCreated(id=tenant_id, name=body.name, created_at=created_at, api_key=key)


@admin.post("/{tenant_id}/api-keys", status_code=status.HTTP_201_CREATED)
async def issue_api_key(tenant_id: int, pool: Pool) -> ApiKeyIssued:
    async with pool.connection() as conn:
        key = await svc.issue_api_key(conn, tenant_id)
    if key is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Tenant not found")
    return ApiKeyIssued(tenant_id=tenant_id, api_key=key)


@admin.post("/{tenant_id}/api-keys/revoke", status_code=status.HTTP_204_NO_CONTENT)
async def revoke_api_key(tenant_id: int, body: ApiKeyRevoke, pool: Pool) -> None:
    async with pool.connection() as conn:
        revoked = await svc.revoke_api_key(conn, tenant_id, body.api_key)
    if not revoked:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "No such active key for this tenant")


@router.get("/me")
async def me(tenant: CurrentTenant) -> Me:
    """Which tenant the presented API key belongs to."""
    return Me(tenant_id=tenant.id)
