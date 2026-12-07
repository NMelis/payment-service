from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.messaging import PAYMENTS_NEW_ROUTING_KEY
from app.models import OutboxEvent, Payment
from app.schemas import PaymentCreate, PaymentCreatedEvent


class IdempotencyConflictError(Exception):
    """The idempotency key was already used for a request with a different body."""


async def create_payment(
    session: AsyncSession, data: PaymentCreate, idempotency_key: str
) -> tuple[Payment, bool]:
    """Create a payment and its outbox event in one transaction.

    Returns the payment and whether it was created by this call. A repeated request
    with the same key and body returns the existing payment instead.
    """
    request_hash = data.fingerprint()
    # The unique index decides which of two concurrent requests wins, so there is no
    # check-then-insert race. The loser's INSERT waits for the winner and does nothing.
    payment = await session.scalar(
        insert(Payment)
        .values(
            amount=data.amount,
            currency=data.currency,
            description=data.description,
            meta=data.metadata,
            webhook_url=str(data.webhook_url),
            idempotency_key=idempotency_key,
            request_hash=request_hash,
        )
        .on_conflict_do_nothing(index_elements=[Payment.idempotency_key])
        .returning(Payment)
    )
    if payment is None:
        result = await session.execute(
            select(Payment).where(Payment.idempotency_key == idempotency_key)
        )
        existing = result.scalar_one()
        if existing.request_hash != request_hash:
            raise IdempotencyConflictError
        return existing, False

    event = PaymentCreatedEvent(payment_id=payment.id)
    session.add(
        OutboxEvent(routing_key=PAYMENTS_NEW_ROUTING_KEY, payload=event.model_dump(mode="json"))
    )
    await session.commit()
    return payment, True
