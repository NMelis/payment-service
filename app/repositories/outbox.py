import uuid
from collections.abc import Collection
from typing import Any

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.dto import OutboxEventDTO
from app.models import OutboxEvent


class OutboxRepository:
    """Data access for outbox events. Returns DTOs and never commits: the caller owns
    the transaction."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, routing_key: str, payload: dict[str, Any]) -> None:
        self._session.add(OutboxEvent(routing_key=routing_key, payload=payload))

    async def lock_unpublished(self, limit: int) -> list[OutboxEventDTO]:
        """The oldest unpublished events, row-locked until the transaction ends.

        Rows locked by another relay are skipped: parallel relays take disjoint batches
        instead of publishing the same events. Ids are time-ordered (UUIDv7), so the
        primary key index serves both the order and the limit.
        """
        events = await self._session.scalars(
            select(OutboxEvent)
            .order_by(OutboxEvent.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return [OutboxEventDTO.model_validate(event) for event in events]

    async def delete_published(self, event_ids: Collection[uuid.UUID]) -> None:
        """Remove events the broker has confirmed: the table keeps only the backlog."""
        if not event_ids:
            return
        await self._session.execute(
            delete(OutboxEvent)
            .where(OutboxEvent.id.in_(event_ids))
            .execution_options(synchronize_session=False)
        )
