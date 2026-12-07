from sqlalchemy.ext.asyncio import AsyncSession

from app.dto import NewPaymentDTO, PaymentDTO
from app.messaging import PAYMENTS_NEW_ROUTING_KEY
from app.repositories.outbox import OutboxRepository
from app.repositories.payments import PaymentRepository
from app.schemas import PaymentCreatedEvent


class IdempotencyConflictError(Exception):
    """The idempotency key was already used for a request with a different body."""


async def create_payment(
    session: AsyncSession, new_payment: NewPaymentDTO
) -> tuple[PaymentDTO, bool]:
    """Create a payment and its outbox event in one transaction.

    Returns the payment and whether it was created by this call. A repeated request
    with the same key and body returns the existing payment instead.
    """
    payment, created = await PaymentRepository(session).get_or_create(new_payment)
    if not created:
        if payment.request_hash != new_payment.request_hash:
            raise IdempotencyConflictError
        return payment, False

    event = PaymentCreatedEvent(payment_id=payment.id)
    OutboxRepository(session).add(PAYMENTS_NEW_ROUTING_KEY, event.model_dump(mode="json"))
    await session.commit()  # the payment and its event become visible together
    return payment, True
