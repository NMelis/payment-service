"""The consumer wired to a real RabbitMQ: retries through delay queues and dead-lettering."""

import asyncio
import time
import uuid

import httpx
import pytest
from faststream.rabbit import RabbitBroker
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import Settings
from app.enums import PaymentStatus
from app.messaging import ATTEMPT_HEADER, PAYMENTS_DLQ, PAYMENTS_EXCHANGE, PAYMENTS_NEW_ROUTING_KEY
from app.models import Payment
from tests.fakes import (
    FakeGateway,
    StartConsumer,
    WebhookReceiver,
    create_pending_payment,
    wait_until,
)


async def publish_event(broker: RabbitBroker, payment_id: uuid.UUID | str) -> None:
    await broker.publish(
        {"payment_id": str(payment_id)},
        exchange=PAYMENTS_EXCHANGE,
        routing_key=PAYMENTS_NEW_ROUTING_KEY,
    )


async def wait_for_dead_letter(broker: RabbitBroker):
    dlq = await broker.declare_queue(PAYMENTS_DLQ)
    messages = []

    async def received() -> bool:
        message = await dlq.get(no_ack=True, fail=False)
        if message is not None:
            messages.append(message)
        return bool(messages)

    await wait_until(received)
    return messages[0]


async def test_processes_payment_and_sends_webhook(
    start_consumer: StartConsumer,
    broker: RabbitBroker,
    session_factory: async_sessionmaker,
    receiver: WebhookReceiver,
) -> None:
    payment_id = await create_pending_payment(session_factory)
    await start_consumer(FakeGateway(PaymentStatus.SUCCEEDED))

    await publish_event(broker, payment_id)
    await wait_until(lambda: bool(receiver.received))

    async with session_factory() as session:
        assert (await session.get(Payment, payment_id)).status == PaymentStatus.SUCCEEDED
    assert receiver.payloads[0]["status"] == "succeeded"


async def test_failed_webhook_is_retried_with_exponential_backoff(
    start_consumer: StartConsumer,
    broker: RabbitBroker,
    session_factory: async_sessionmaker,
    receiver: WebhookReceiver,
    settings: Settings,
) -> None:
    payment_id = await create_pending_payment(session_factory)
    gateway = FakeGateway(PaymentStatus.SUCCEEDED)
    receiver.responses = [500, 500]  # the third attempt succeeds
    await start_consumer(gateway)

    await publish_event(broker, payment_id)
    await wait_until(lambda: len(receiver.received) == 3)

    times = [received_at for received_at, _ in receiver.received]
    base = settings.retry_base_delay
    assert times[1] - times[0] >= base
    assert times[2] - times[1] >= base * 2
    assert gateway.calls == 1  # retries only resend the webhook
    await asyncio.sleep(base * 4)
    assert len(receiver.received) == 3
    assert (await (await broker.declare_queue(PAYMENTS_DLQ)).get(fail=False)) is None


async def test_message_is_dead_lettered_after_max_attempts(
    start_consumer: StartConsumer,
    broker: RabbitBroker,
    session_factory: async_sessionmaker,
    receiver: WebhookReceiver,
    settings: Settings,
) -> None:
    payment_id = await create_pending_payment(session_factory)
    receiver.responses = [500] * 10
    await start_consumer(FakeGateway(PaymentStatus.SUCCEEDED))

    await publish_event(broker, payment_id)
    dead_letter = await wait_for_dead_letter(broker)

    assert len(receiver.received) == settings.max_attempts == 3
    assert dead_letter.headers[ATTEMPT_HEADER] == 3
    assert dead_letter.body == f'{{"payment_id":"{payment_id}"}}'.encode()


async def test_unreachable_merchant_is_retried(
    start_consumer: StartConsumer,
    broker: RabbitBroker,
    session_factory: async_sessionmaker,
    receiver: WebhookReceiver,
) -> None:
    payment_id = await create_pending_payment(session_factory)
    receiver.responses = [httpx.ConnectError("Connection refused")]
    await start_consumer(FakeGateway(PaymentStatus.SUCCEEDED))

    await publish_event(broker, payment_id)
    await wait_until(lambda: len(receiver.received) == 2)

    assert receiver.payloads[1]["status"] == "succeeded"


async def test_rejected_webhook_is_dead_lettered_without_retries(
    start_consumer: StartConsumer,
    broker: RabbitBroker,
    session_factory: async_sessionmaker,
    receiver: WebhookReceiver,
) -> None:
    payment_id = await create_pending_payment(session_factory)
    receiver.responses = [404]  # e.g. a wrong webhook_url: retrying won't fix it
    await start_consumer(FakeGateway(PaymentStatus.SUCCEEDED))

    await publish_event(broker, payment_id)
    dead_letter = await wait_for_dead_letter(broker)

    assert len(receiver.received) == 1
    assert ATTEMPT_HEADER not in dead_letter.headers


async def test_failed_retry_scheduling_dead_letters_the_message(
    start_consumer: StartConsumer,
    broker: RabbitBroker,
    session_factory: async_sessionmaker,
    receiver: WebhookReceiver,
) -> None:
    payment_id = await create_pending_payment(session_factory)
    receiver.responses = [500]
    # No delay queue is declared for this delay, so publishing the retry fails. The message
    # must be dead-lettered, not requeued into an immediate redelivery loop.
    await start_consumer(FakeGateway(PaymentStatus.SUCCEEDED), retry_base_delay=0.777)

    await publish_event(broker, payment_id)
    dead_letter = await wait_for_dead_letter(broker)

    assert len(receiver.received) == 1
    assert ATTEMPT_HEADER not in dead_letter.headers


@pytest.mark.parametrize(
    "body",
    [{"payment_id": str(uuid.uuid4())}, {"unexpected": "shape"}, b"not json"],
    ids=["unknown payment", "invalid event", "not json"],
)
async def test_unprocessable_message_is_dead_lettered_without_retries(
    start_consumer: StartConsumer,
    broker: RabbitBroker,
    receiver: WebhookReceiver,
    body: dict | bytes,
) -> None:
    gateway = FakeGateway(PaymentStatus.SUCCEEDED)
    await start_consumer(gateway)

    await broker.publish(body, exchange=PAYMENTS_EXCHANGE, routing_key=PAYMENTS_NEW_ROUTING_KEY)
    dead_letter = await wait_for_dead_letter(broker)

    assert ATTEMPT_HEADER not in dead_letter.headers
    assert gateway.calls == 0
    assert receiver.received == []


async def test_processes_payments_concurrently(
    start_consumer: StartConsumer,
    broker: RabbitBroker,
    session_factory: async_sessionmaker,
    receiver: WebhookReceiver,
) -> None:
    payment_ids = [await create_pending_payment(session_factory) for _ in range(5)]
    await start_consumer(FakeGateway(PaymentStatus.SUCCEEDED, delay=0.5), consumer_prefetch=5)

    started = time.monotonic()
    for payment_id in payment_ids:
        await publish_event(broker, payment_id)
    await wait_until(lambda: len(receiver.received) == 5)

    assert time.monotonic() - started < 1.5  # sequential processing would take 2.5 s
