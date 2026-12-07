import asyncio
import uuid

import httpx
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.dto import PaymentDTO
from app.enums import PaymentStatus
from app.models import Payment
from app.services.gateway import PaymentGatewayEmulator
from app.services.processing import (
    PaymentNotFoundError,
    WebhookRejectedError,
    process_payment,
)
from app.uow import UnitOfWorkFactory
from tests.fakes import FakeGateway, WebhookReceiver, create_pending_payment


async def get_payment(session_factory: async_sessionmaker, payment_id) -> Payment:
    async with session_factory() as session:
        return await session.get(Payment, payment_id)


@pytest.mark.parametrize("outcome", [PaymentStatus.SUCCEEDED, PaymentStatus.FAILED])
async def test_stores_gateway_result_and_sends_webhook(
    session_factory: async_sessionmaker, uow_factory: UnitOfWorkFactory, outcome: PaymentStatus
) -> None:
    payment_id = await create_pending_payment(session_factory)
    receiver = WebhookReceiver()

    async with receiver.client() as http_client:
        await process_payment(payment_id, uow_factory, FakeGateway(outcome), http_client)

    payment = await get_payment(session_factory, payment_id)
    assert payment.status == outcome
    assert payment.processed_at is not None
    assert receiver.payloads == [
        {
            "payment_id": str(payment_id),
            "status": outcome.value,
            "amount": "100.00",
            "currency": "USD",
            "processed_at": payment.processed_at.isoformat().replace("+00:00", "Z"),
        }
    ]


async def test_redelivery_resends_webhook_without_charging_again(
    session_factory: async_sessionmaker,
    uow_factory: UnitOfWorkFactory,
) -> None:
    payment_id = await create_pending_payment(session_factory)
    gateway = FakeGateway(PaymentStatus.SUCCEEDED, PaymentStatus.FAILED)
    receiver = WebhookReceiver()

    async with receiver.client() as http_client:
        await process_payment(payment_id, uow_factory, gateway, http_client)
        await process_payment(payment_id, uow_factory, gateway, http_client)

    assert gateway.calls == 1
    assert [p["status"] for p in receiver.payloads] == ["succeeded", "succeeded"]


async def test_concurrent_duplicates_agree_on_one_result(
    session_factory: async_sessionmaker,
    uow_factory: UnitOfWorkFactory,
) -> None:
    payment_id = await create_pending_payment(session_factory)
    # Both deliveries see a pending payment; the gateway answers them differently.
    gateway = FakeGateway(PaymentStatus.SUCCEEDED, PaymentStatus.FAILED, delay=0.1)
    receiver = WebhookReceiver()

    async with receiver.client() as http_client:
        await asyncio.gather(
            process_payment(payment_id, uow_factory, gateway, http_client),
            process_payment(payment_id, uow_factory, gateway, http_client),
        )

    stored = (await get_payment(session_factory, payment_id)).status
    assert [p["status"] for p in receiver.payloads] == [stored.value, stored.value]


@pytest.mark.parametrize(
    "response, error",
    [
        (503, httpx.HTTPStatusError),
        (429, httpx.HTTPStatusError),
        (408, httpx.HTTPStatusError),
        (httpx.ConnectError("Connection refused"), httpx.ConnectError),
        (404, WebhookRejectedError),
        (410, WebhookRejectedError),
        (301, WebhookRejectedError),
    ],
    ids=["503", "429", "408", "unreachable", "404", "410", "301"],
)
async def test_webhook_failure_is_retryable_or_permanent(
    session_factory: async_sessionmaker,
    uow_factory: UnitOfWorkFactory,
    response: int | httpx.HTTPError,
    error: type[Exception],
) -> None:
    payment_id = await create_pending_payment(session_factory)
    receiver = WebhookReceiver()
    receiver.responses = [response]

    async with receiver.client() as http_client:
        with pytest.raises(error):
            await process_payment(
                payment_id, uow_factory, FakeGateway(PaymentStatus.SUCCEEDED), http_client
            )

    # The result is stored before the webhook, so a retry only has to resend it.
    assert (await get_payment(session_factory, payment_id)).status == PaymentStatus.SUCCEEDED


async def test_unknown_payment_raises(uow_factory: UnitOfWorkFactory) -> None:
    gateway = FakeGateway(PaymentStatus.SUCCEEDED)

    async with WebhookReceiver().client() as http_client:
        with pytest.raises(PaymentNotFoundError):
            await process_payment(uuid.uuid4(), uow_factory, gateway, http_client)

    assert gateway.calls == 0


@pytest.mark.parametrize(
    "success_rate, expected", [(1, PaymentStatus.SUCCEEDED), (0, PaymentStatus.FAILED)]
)
async def test_gateway_emulator_outcome_follows_success_rate(
    success_rate: float, expected: PaymentStatus
) -> None:
    gateway = PaymentGatewayEmulator(min_delay=0, max_delay=0.01, success_rate=success_rate)

    # The emulator ignores the payment itself.
    assert await gateway.charge(PaymentDTO.model_construct()) == expected
