"""Outbox relay: moves events committed to the `outbox` table into RabbitMQ.

Delivery is at-least-once: if the process dies after publishing but before the commit,
those events are published again on restart. Consumers must tolerate duplicates.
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
from app.messaging import PAYMENTS_EXCHANGE, PUBLISH_TIMEOUT, create_broker, declare_topology
from app.models import OutboxEvent

logger = logging.getLogger(__name__)

MAX_ERROR_BACKOFF = 10  # seconds between attempts while publishing keeps failing


async def publish_pending_events(
    session_factory: async_sessionmaker, broker: RabbitBroker, batch_size: int
) -> int:
    """Publish one batch of unpublished events and mark them published. Returns the count.

    If a publish fails, the error propagates, but the events the broker confirmed before
    it are still committed as published: fewer duplicates on the next attempt.
    """
    async with session_factory() as session:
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
        try:
            for event in events:
                # Returns only after the broker confirms the message (publisher confirms).
                await broker.publish(
                    event.payload,
                    exchange=PAYMENTS_EXCHANGE,
                    routing_key=event.routing_key,
                    message_id=str(event.id),
                    persist=True,
                    mandatory=True,
                    timeout=PUBLISH_TIMEOUT,
                )
                event.published_at = func.now()
        finally:
            await session.commit()
    return len(events)


async def run_relay(settings: Settings, stop: asyncio.Event) -> None:
    engine = create_engine(settings.database_url)
    session_factory = create_session_factory(engine)
    try:
        async with create_broker(settings) as broker:
            await declare_topology(broker, settings)
            logger.info("Outbox relay started")
            failures = 0
            while not stop.is_set():
                try:
                    published = await publish_pending_events(
                        session_factory, broker, settings.outbox_batch_size
                    )
                    failures = 0
                except Exception:
                    failures += 1
                    logger.exception("Failed to publish outbox events (%d in a row)", failures)
                    published = 0
                if published:
                    logger.info("Published %d outbox events", published)
                if published < settings.outbox_batch_size:  # caught up or failing: wait
                    # Back off while the broker or the DB is down instead of hammering it.
                    delay = min(settings.outbox_poll_interval * 2**failures, MAX_ERROR_BACKOFF)
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(stop.wait(), delay)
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
