"""Response models for the read API."""

from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field


class Granularity(StrEnum):
    hour = "hour"
    day = "day"
    month = "month"


class Bucket(BaseModel):
    start: datetime
    quantity: int
    events: int


class Totals(BaseModel):
    quantity: int
    events: int


class MetricUsage(BaseModel):
    metric: str
    total: Totals
    buckets: list[Bucket] = Field(description="Only buckets with usage; empty ones are omitted.")


class UsageResponse(BaseModel):
    from_: datetime = Field(alias="from", description="Effective start (rounded down to the hour).")
    to: datetime = Field(description="Effective end, exclusive (rounded up to the hour).")
    granularity: Granularity
    tz: str
    metrics: list[MetricUsage]

    model_config = {"populate_by_name": True}


class EventOut(BaseModel):
    event_id: UUID
    metric: str
    quantity: int
    timestamp: datetime
    received_at: datetime
    properties: dict[str, Any] | None


class EventPage(BaseModel):
    events: list[EventOut]
    next_cursor: str | None = Field(description="Pass as `cursor` for the next page; null at the end.")
