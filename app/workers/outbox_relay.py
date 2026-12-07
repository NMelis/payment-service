"""Outbox relay: moves events committed to the `outbox` table into RabbitMQ.

Delivery is at-least-once: if the process dies after publishing but before the commit,
the batch is published again on restart. Consumers must tolerate duplicates.
"""

import asyncio
import contextlib
import logging
import signal

from faststream.rabbit import RabbitBroker
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import Settings, get_settings
from app.db import create_engine, create_session_factory
from app.messaging import PAYMENTS_EXCHANGE, create_broker, declare_topology
from app.models import OutboxEvent

logger = logging.getLogger(__name__)


async def publish_pending_events(
    session_factory: async_sessionmaker, broker: RabbitBroker, batch_size: int
) -> int:
    """Publish one batch of unpublished events and mark them published. Returns the count.

    If any publish fails, the transaction rolls back and the whole batch stays pending.
    """
    async with session_factory() as session, session.begin():
        events = (
            await session.scalars(
                select(OutboxEvent)
                .where(OutboxEvent.published_at.is_(None))
                .order_by(OutboxEvent.created_at)
                .limit(batch_size)
                # Parallel relays take disjoint batches instead of publishing the same rows.
                .with_for_update(skip_locked=True)
            )
        ).all()
        for event in events:
            # Returns only after the broker confirms the message (publisher confirms).
            await broker.publish(
                event.payload,
                exchange=PAYMENTS_EXCHANGE,
                routing_key=event.routing_key,
                message_id=str(event.id),
                persist=True,
                mandatory=True,
            )
            event.published_at = func.now()
    return len(events)


async def run_relay(settings: Settings, stop: asyncio.Event) -> None:
    engine = create_engine(settings.database_url)
    session_factory = create_session_factory(engine)
    try:
        async with create_broker(settings) as broker:
            await declare_topology(broker, settings)
            logger.info("Outbox relay started")
            while not stop.is_set():
                try:
                    published = await publish_pending_events(
                        session_factory, broker, settings.outbox_batch_size
                    )
                except Exception:
                    logger.exception("Failed to publish outbox events, retrying later")
                    published = 0
                if published:
                    logger.info("Published %d outbox events", published)
                if published < settings.outbox_batch_size:  # caught up: wait for new events
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(stop.wait(), settings.outbox_poll_interval)
    finally:
        await engine.dispose()
    logger.info("Outbox relay stopped")


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await run_relay(get_settings(), stop)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    asyncio.run(main())
