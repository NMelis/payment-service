"""The whole pipeline in one process: API -> outbox -> relay -> RabbitMQ -> consumer -> webhook."""

import asyncio

from faststream.rabbit import RabbitBroker
from httpx import AsyncClient

from app.config import Settings
from app.models import PaymentStatus
from app.workers.outbox_relay import run_relay
from tests.fakes import WEBHOOK_URL, FakeGateway, StartConsumer, WebhookReceiver, wait_until


async def test_created_payment_is_processed_and_reported(
    client: AsyncClient,
    settings: Settings,
    broker: RabbitBroker,  # clean queues
    start_consumer: StartConsumer,
    receiver: WebhookReceiver,
) -> None:
    await start_consumer(FakeGateway(PaymentStatus.SUCCEEDED))
    stop_relay = asyncio.Event()
    relay = asyncio.create_task(run_relay(settings, stop_relay))

    try:
        response = await client.post(
            "/api/v1/payments",
            json={
                "amount": "250.00",
                "currency": "EUR",
                "description": "End to end",
                "webhook_url": WEBHOOK_URL,
            },
            headers={"Idempotency-Key": "end-to-end"},
        )
        payment_id = response.json()["payment_id"]
        await wait_until(lambda: bool(receiver.received))
    finally:
        stop_relay.set()
        await asyncio.wait_for(relay, timeout=5)  # the relay stops on the event

    assert receiver.payloads[0]["payment_id"] == payment_id
    assert receiver.payloads[0]["status"] == "succeeded"
    payment = (await client.get(f"/api/v1/payments/{payment_id}")).json()
    assert payment["status"] == "succeeded"
    assert payment["processed_at"] is not None
