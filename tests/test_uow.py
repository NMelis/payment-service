import pytest

from app.messaging import PAYMENTS_NEW_ROUTING_KEY
from app.uow import UnitOfWorkFactory


async def test_changes_are_saved_only_by_commit(uow_factory: UnitOfWorkFactory) -> None:
    async with uow_factory() as uow:
        uow.outbox.add(PAYMENTS_NEW_ROUTING_KEY, {"step": "not committed"})
        # The query flushes the insert: it is in the transaction, and still rolled back.
        assert len(await uow.outbox.lock_unpublished(limit=10)) == 1

    with pytest.raises(RuntimeError):
        async with uow_factory() as uow:
            uow.outbox.add(PAYMENTS_NEW_ROUTING_KEY, {"step": "failed"})
            await uow.outbox.lock_unpublished(limit=10)
            raise RuntimeError

    async with uow_factory() as uow:
        uow.outbox.add(PAYMENTS_NEW_ROUTING_KEY, {"step": "committed"})
        await uow.commit()

    async with uow_factory() as uow:
        events = await uow.outbox.lock_unpublished(limit=10)
    assert [event.payload for event in events] == [{"step": "committed"}]
