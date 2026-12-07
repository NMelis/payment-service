import asyncio
import json
import uuid

import pytest
from aiormq.exceptions import PublishError
from faststream.rabbit import RabbitBroker
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.messaging import PAYMENTS_NEW_ROUTING_KEY, PAYMENTS_QUEUE
from app.models import OutboxEvent
from app.uow import UnitOfWorkFactory
from app.workers.outbox_relay import publish_pending_events


async def add_events(
    session_factory: async_sessionmaker, count: int, routing_key: str = PAYMENTS_NEW_ROUTING_KEY
) -> list[OutboxEvent]:
    events = [
        OutboxEvent(routing_key=routing_key, payload={"payment_id": str(uuid.uuid4())})
        for _ in range(count)
    ]
    async with session_factory() as session:
        session.add_all(events)
        await session.commit()
    return events


async def drain(broker: RabbitBroker) -> list:
    queue = await broker.declare_queue(PAYMENTS_QUEUE)
    messages = []
    while (message := await queue.get(no_ack=True, fail=False)) is not None:
        messages.append(message)
    return messages


async def unpublished(session_factory: async_sessionmaker) -> list[OutboxEvent]:
    """Published events are deleted, so whatever is left in the outbox is unpublished."""
    async with session_factory() as session:
        return list((await session.scalars(select(OutboxEvent))).all())


async def test_publishes_pending_events_and_removes_them(
    session_factory: async_sessionmaker, uow_factory: UnitOfWorkFactory, broker: RabbitBroker
) -> None:
    events = await add_events(session_factory, 3)

    assert await publish_pending_events(uow_factory, broker, batch_size=10) == 3
    assert await publish_pending_events(uow_factory, broker, batch_size=10) == 0

    messages = await drain(broker)
    assert {m.message_id: json.loads(m.body) for m in messages} == {
        str(e.id): e.payload for e in events
    }
    assert all(m.delivery_mode == 2 for m in messages)  # persistent
    assert await unpublished(session_factory) == []


async def test_publishes_in_batches(
    session_factory: async_sessionmaker, uow_factory: UnitOfWorkFactory, broker: RabbitBroker
) -> None:
    await add_events(session_factory, 3)

    assert await publish_pending_events(uow_factory, broker, batch_size=2) == 2
    assert len(await unpublished(session_factory)) == 1


async def test_unroutable_event_stays_pending(
    session_factory: async_sessionmaker, uow_factory: UnitOfWorkFactory, broker: RabbitBroker
) -> None:
    # No queue is bound for this routing key: RabbitMQ returns the message, and that must
    # be an error rather than a silently lost event marked as published.
    await add_events(session_factory, 1, routing_key="nowhere")

    with pytest.raises(PublishError):
        await publish_pending_events(uow_factory, broker, batch_size=10)

    assert len(await unpublished(session_factory)) == 1


async def test_events_confirmed_before_a_failure_are_not_published_again(
    session_factory: async_sessionmaker, uow_factory: UnitOfWorkFactory, broker: RabbitBroker
) -> None:
    # Ids are time-ordered, so events are published in the order they were added.
    [first] = await add_events(session_factory, 1)
    await add_events(session_factory, 1, routing_key="nowhere")
    await add_events(session_factory, 1)

    with pytest.raises(PublishError):
        await publish_pending_events(uow_factory, broker, batch_size=10)

    assert [m.message_id for m in await drain(broker)] == [str(first.id)]
    assert len(await unpublished(session_factory)) == 2


async def test_parallel_relays_do_not_publish_an_event_twice(
    session_factory: async_sessionmaker, uow_factory: UnitOfWorkFactory, broker: RabbitBroker
) -> None:
    await add_events(session_factory, 20)

    published = await asyncio.gather(
        *(publish_pending_events(uow_factory, broker, batch_size=5) for _ in range(4))
    )

    assert sum(published) == 20
    messages = await drain(broker)
    assert len({m.message_id for m in messages}) == len(messages) == 20
