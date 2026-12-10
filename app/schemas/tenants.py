"""Request and response models for tenants and API keys."""

from datetime import datetime

from pydantic import BaseModel, Field


class TenantCreate(BaseModel):
    name: str = Field(min_length=1, max_length=200)


class TenantCreated(BaseModel):
    id: int
    name: str
    created_at: datetime
    api_key: str = Field(description="Shown once. Only its hash is stored.")


class ApiKeyIssued(BaseModel):
    tenant_id: int
    api_key: str = Field(description="Shown once. Only its hash is stored.")


class ApiKeyRevoke(BaseModel):
    api_key: str


class Me(BaseModel):
    tenant_id: int
