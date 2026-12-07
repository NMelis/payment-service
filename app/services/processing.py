import uuid
from typing import Protocol

import httpx

from app.dto import PaymentDTO
from app.models import PaymentStatus
from app.schemas import PaymentWebhook
from app.uow import UnitOfWorkFactory


class PaymentGateway(Protocol):
    async def charge(self, payment: PaymentDTO) -> PaymentStatus: ...


class PaymentNotFoundError(Exception):
    pass


async def process_payment(
    payment_id: uuid.UUID,
    uow_factory: UnitOfWorkFactory,
    gateway: PaymentGateway,
    http_client: httpx.AsyncClient,
) -> None:
    """Charge a pending payment, then notify the merchant.

    Safe to repeat for the same payment (redelivery, retry): the gateway is called only
    while the payment is pending, and the webhook always reports the stored result.
    """
    # Separate units of work: no DB connection is held while the gateway works.
    async with uow_factory() as uow:
        payment = await uow.payments.get(payment_id)
    if payment is None:
        raise PaymentNotFoundError(payment_id)

    if payment.status == PaymentStatus.PENDING:
        status = await gateway.charge(payment)
        async with uow_factory() as uow:
            # A concurrent duplicate delivery may have stored its result first:
            # the stored payment is what the webhook reports.
            payment = await uow.payments.set_result_if_pending(payment.id, status)
            await uow.commit()

    await send_webhook(http_client, payment)


async def send_webhook(http_client: httpx.AsyncClient, payment: PaymentDTO) -> None:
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
