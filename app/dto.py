"""Data transfer objects: what repositories return and services and views work with.

ORM models never leave the repositories. DTOs are plain frozen models (fields can't be
reassigned), detached from any database session: changing one never changes the database.
They know nothing about the ORM; mapping to and from it is the repositories' job.
"""

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict

from app.enums import Currency, PaymentStatus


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
    metadata: dict[str, Any]
    webhook_url: str
    status: PaymentStatus
    created_at: datetime
    processed_at: datetime | None


class OutboxEventDTO(DTO):
    id: uuid.UUID
    routing_key: str
    payload: dict[str, Any]
