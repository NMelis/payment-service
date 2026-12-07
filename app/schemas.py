import hashlib
import json
import uuid
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, HttpUrl

from app.dto import NewPaymentDTO
from app.models import Currency, PaymentStatus

Amount = Annotated[
    Decimal,
    Field(gt=0, max_digits=18, decimal_places=2, examples=["1500.00"]),
    # 100, 100.0 and 100.00 are the same amount: normalize so the request hash agrees.
    AfterValidator(lambda value: value.quantize(Decimal("0.01"))),
]


class PaymentCreate(BaseModel):
    amount: Amount
    currency: Currency
    description: str = Field(min_length=1, max_length=1000)
    metadata: dict[str, Any] = Field(default_factory=dict)
    webhook_url: HttpUrl

    def fingerprint(self) -> str:
        """Stable hash of the request, used to tell a retry from a reused idempotency key."""
        body = json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(body.encode()).hexdigest()

    def to_dto(self, idempotency_key: str) -> NewPaymentDTO:
        return NewPaymentDTO(
            idempotency_key=idempotency_key,
            request_hash=self.fingerprint(),
            amount=self.amount,
            currency=self.currency,
            description=self.description,
            metadata=self.metadata,
            webhook_url=str(self.webhook_url),
        )


class PaymentAccepted(BaseModel):
    payment_id: uuid.UUID
    status: PaymentStatus
    created_at: datetime


class PaymentRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None


class PaymentCreatedEvent(BaseModel):
    """Message published to `payments.new`: the consumer reads the payment itself from the DB."""

    payment_id: uuid.UUID


class PaymentWebhook(BaseModel):
    payment_id: uuid.UUID
    status: PaymentStatus
    amount: Decimal
    currency: Currency
    processed_at: datetime | None
