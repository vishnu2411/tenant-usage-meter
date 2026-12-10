"""Request and response models for event ingestion."""

import json
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any
from uuid import UUID

from pydantic import BaseModel, Field, field_validator

MAX_BATCH = 1000
MAX_FUTURE = timedelta(minutes=5)
MAX_PAST = timedelta(days=35)
MAX_PROPERTIES_BYTES = 1024
BIGINT_MAX = 2**63 - 1

MetricName = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_.]{0,62}$")]


class EventIn(BaseModel):
    event_id: UUID = Field(description="Client-generated idempotency key. UUIDv7 recommended.")
    metric: MetricName
    quantity: int = Field(ge=0, le=BIGINT_MAX, description="In the metric's smallest unit.")
    timestamp: datetime = Field(description="When the usage happened. Must include a time zone.")
    properties: dict[str, Any] | None = None

    @field_validator("timestamp")
    @classmethod
    def timestamp_in_window(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("timestamp must include a time zone, e.g. 2026-12-10T10:00:00Z")
        now = datetime.now(UTC)
        if v > now + MAX_FUTURE:
            raise ValueError("timestamp is more than 5 minutes in the future")
        if v < now - MAX_PAST:
            raise ValueError("timestamp is more than 35 days in the past")
        return v

    @field_validator("properties")
    @classmethod
    def properties_size(cls, v: dict[str, Any] | None) -> dict[str, Any] | None:
        if v is not None and len(json.dumps(v, separators=(",", ":"))) > MAX_PROPERTIES_BYTES:
            raise ValueError(f"properties must be at most {MAX_PROPERTIES_BYTES} bytes as JSON")
        return v


class EventBatch(BaseModel):
    events: list[EventIn] = Field(min_length=1, max_length=MAX_BATCH)


class IngestResult(BaseModel):
    accepted: int = Field(description="Events stored by this request.")
    duplicates: int = Field(description="Events skipped because their event_id was already stored.")
