import uuid
from typing import Protocol

import httpx

from app.dto import PaymentDTO
from app.models import PaymentStatus
from app.schemas import PaymentWebhook
from app.uow import UnitOfWorkFactory


class PaymentGateway(Protocol):
    async def charge(self, payment: PaymentDTO) -> PaymentStatus: ...


# Merchant responses worth retrying besides 5xx: the request may succeed later.
RETRYABLE_STATUS_CODES = {408, 429}


class PermanentProcessingError(Exception):
    """A failure that retrying the same message won't fix."""


class PaymentNotFoundError(PermanentProcessingError):
    pass


class WebhookRejectedError(PermanentProcessingError):
    """The merchant refused the webhook for good, e.g. 404 or 410 for a wrong URL."""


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
    """POST the payment result to the merchant.

    Raises WebhookRejectedError if a retry can't help, and httpx errors (network errors,
    timeouts, 5xx, 408, 429) if it can.
    """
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
    if response.is_success:
        return
    if response.is_server_error or response.status_code in RETRYABLE_STATUS_CODES:
        response.raise_for_status()
    raise WebhookRejectedError(f"merchant answered HTTP {response.status_code}")
