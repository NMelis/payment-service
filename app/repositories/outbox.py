import uuid
from collections.abc import Collection
from typing import Any

from sqlalchemy import func, select, update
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
        instead of publishing the same events.
        """
        events = await self._session.scalars(
            select(OutboxEvent)
            .where(OutboxEvent.published_at.is_(None))
            .order_by(OutboxEvent.created_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return [OutboxEventDTO.model_validate(event) for event in events]

    async def mark_published(self, event_ids: Collection[uuid.UUID]) -> None:
        if not event_ids:
            return
        await self._session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id.in_(event_ids))
            .values(published_at=func.now())
            .execution_options(synchronize_session=False)
        )
