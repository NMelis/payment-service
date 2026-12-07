import uuid
from typing import Protocol

import httpx
from sqlalchemy import func, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.models import Payment, PaymentStatus
from app.schemas import PaymentWebhook


class PaymentGateway(Protocol):
    async def charge(self, payment: Payment) -> PaymentStatus: ...


class PaymentNotFoundError(Exception):
    pass


async def process_payment(
    payment_id: uuid.UUID,
    session_factory: async_sessionmaker,
    gateway: PaymentGateway,
    http_client: httpx.AsyncClient,
) -> None:
    """Charge a pending payment, then notify the merchant.

    Safe to repeat for the same payment (redelivery, retry): the gateway is called only
    while the payment is pending, and the webhook always reports the stored result.
    """
    async with session_factory() as session:
        payment = await session.get(Payment, payment_id)
        if payment is None:
            raise PaymentNotFoundError(payment_id)
        # End the read transaction: no DB connection is held while the gateway works.
        await session.commit()

        if payment.status == PaymentStatus.PENDING:
            status = await gateway.charge(payment)
            # The status guard makes a concurrent duplicate delivery a no-op
            # instead of overwriting the result of the one that finished first.
            await session.execute(
                update(Payment)
                .where(Payment.id == payment.id, Payment.status == PaymentStatus.PENDING)
                .values(status=status, processed_at=func.now())
                .execution_options(synchronize_session=False)
            )
            await session.commit()
            await session.refresh(payment)

    await send_webhook(http_client, payment)


async def send_webhook(http_client: httpx.AsyncClient, payment: Payment) -> None:
    """POST the payment result to the merchant. Any non-2xx response is an error."""
    webhook = PaymentWebhook(
        payment_id=payment.id,
        status=payment.status,
        amount=payment.amount,
        currency=payment.currency,
        processed_at=payment.processed_at,
    )
    response = await http_client.post(
        payment.webhook_url,
        content=webhook.model_dump_json(),
        headers={"Content-Type": "application/json"},
    )
    response.raise_for_status()
