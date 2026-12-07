"""Data transfer objects: what repositories return and services and views work with.

ORM models never leave the repositories. DTOs are immutable snapshots of stored data, so
nothing outside a repository can change the database by changing an object.
"""

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models import Currency, PaymentStatus


class DTO(BaseModel):
    model_config = ConfigDict(frozen=True, from_attributes=True)


class NewPaymentDTO(DTO):
    idempotency_key: str
    request_hash: str
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    webhook_url: str


class PaymentDTO(DTO):
    id: uuid.UUID
    idempotency_key: str
    request_hash: str
    amount: Decimal
    currency: Currency
    description: str
    # The ORM attribute is `meta`: SQLAlchemy reserves `metadata` on models.
    metadata: dict[str, Any] = Field(validation_alias="meta")
    webhook_url: str
    status: PaymentStatus
    created_at: datetime
    processed_at: datetime | None


class OutboxEventDTO(DTO):
    id: uuid.UUID
    routing_key: str
    payload: dict[str, Any]
    created_at: datetime
    published_at: datetime | None
