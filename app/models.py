"""Pydantic request/response models."""

from __future__ import annotations

from datetime import UTC, datetime

from pydantic import BaseModel, Field, field_validator


class EventIn(BaseModel):
    """A single usage event.

    event_id is a *client-supplied idempotency key*: re-sending the same event_id must
    never be counted twice.
    """

    tenant_id: str = Field(..., min_length=1, max_length=256)
    metric: str = Field(..., min_length=1, max_length=256)
    quantity: float = Field(..., ge=0)
    event_id: str = Field(..., min_length=1, max_length=256)
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))

    @field_validator("timestamp")
    @classmethod
    def _ensure_tz(cls, v: datetime) -> datetime:
        # Normalise naive timestamps to UTC so ordering comparisons are well-defined.
        return v if v.tzinfo else v.replace(tzinfo=UTC)


class UsageOut(BaseModel):
    tenant_id: str
    metric: str
    total: float
    last_updated: str | None


class QuotaOut(BaseModel):
    tenant_id: str
    metric: str
    current: float
    limit: float
    allowed: bool
