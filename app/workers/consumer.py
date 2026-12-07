"""Consumer of `payments.new`: charges the payment, stores the result, sends the webhook.

Run with: python -m app.workers.consumer

Failures are retried through the broker, not by sleeping in the handler: the message is
republished to a delay queue (see app.messaging) and acked, so the handler slot is free
during the backoff and pending retries survive a consumer restart. After
`max_attempts` failures the message is rejected and RabbitMQ dead-letters it to the DLQ.
"""

import asyncio
import logging

import httpx
from faststream import AckPolicy, FastStream
from faststream.rabbit import Channel, RabbitBroker, RabbitMessage

from app.config import Settings, get_settings
from app.db import create_engine, create_session_factory
from app.messaging import (
    ATTEMPT_HEADER,
    PAYMENTS_EXCHANGE,
    PAYMENTS_QUEUE,
    PUBLISH_TIMEOUT,
    create_broker,
    declare_topology,
    retry_queue,
)
from app.schemas import PaymentCreatedEvent
from app.services.gateway import PaymentGatewayEmulator
from app.services.processing import PaymentGateway, PermanentProcessingError, process_payment
from app.uow import UnitOfWorkFactory, unit_of_work_factory

logger = logging.getLogger(__name__)


def build_consumer(
    settings: Settings,
    uow_factory: UnitOfWorkFactory,
    gateway: PaymentGateway,
    http_client: httpx.AsyncClient,
) -> RabbitBroker:
    broker = create_broker(settings)

    @broker.subscriber(
        PAYMENTS_QUEUE,
        PAYMENTS_EXCHANGE,
        # prefetch_count bounds how many payments are processed concurrently.
        channel=Channel(prefetch_count=settings.consumer_prefetch),
        # Unhandled exception -> reject without requeue -> dead-lettered to the DLQ.
        # This also covers messages that fail to parse.
        ack_policy=AckPolicy.REJECT_ON_ERROR,
    )
    async def handle_payment_created(event: PaymentCreatedEvent, message: RabbitMessage) -> None:
        attempt = int(message.headers.get(ATTEMPT_HEADER, 1))
        try:
            await process_payment(event.payment_id, uow_factory, gateway, http_client)
        except PermanentProcessingError as error:
            # Payment not found, or the merchant rejected the webhook for good (4xx).
            logger.error("Payment %s: %r, dead-lettering", event.payment_id, error)
            raise
        except Exception as error:
            if attempt >= settings.max_attempts:
                # FastStream logs the traceback when the exception propagates.
                logger.error(
                    "Payment %s failed after %d attempts, dead-lettering",
                    event.payment_id,
                    attempt,
                )
                raise
            # Short line: an expected failure (merchant down) needs no traceback here.
            logger.warning(
                "Attempt %d for payment %s failed, will retry: %r",
                attempt,
                event.payment_id,
                error,
            )
            await schedule_retry(broker, message, attempt, settings.retry_base_delay)

    return broker


async def schedule_retry(
    broker: RabbitBroker, message: RabbitMessage, attempt: int, base_delay: float
) -> None:
    """Republish the message to the delay queue for this attempt; the caller then acks it.

    If this publish fails, the error propagates and the message is dead-lettered, where it
    can be replayed. Requeueing it instead would redeliver it at once, in a tight loop.
    """
    await broker.publish(
        message.body,
        queue=retry_queue(attempt, base_delay),
        headers={ATTEMPT_HEADER: attempt + 1},
        message_id=message.message_id,
        content_type=message.content_type,
        persist=True,
        mandatory=True,
        timeout=PUBLISH_TIMEOUT,
    )


def create_app() -> FastStream:
    settings = get_settings()
    engine = create_engine(settings.database_url)
    http_client = httpx.AsyncClient(timeout=settings.webhook_timeout)
    gateway = PaymentGatewayEmulator(
        min_delay=settings.gateway_min_delay,
        max_delay=settings.gateway_max_delay,
        success_rate=settings.gateway_success_rate,
    )
    uow_factory = unit_of_work_factory(create_session_factory(engine))
    broker = build_consumer(settings, uow_factory, gateway, http_client)
    app = FastStream(broker)

    @app.on_startup
    async def declare_queues() -> None:
        # Retry and dead-letter queues must exist before the first message is consumed.
        await broker.connect()
        await declare_topology(broker, settings)

    @app.after_shutdown
    async def close_resources() -> None:
        await http_client.aclose()
        await engine.dispose()

    return app


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    asyncio.run(create_app().run())  # stops gracefully on SIGINT / SIGTERM
