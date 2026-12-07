import uuid

import pytest

from app.messaging import PAYMENTS_NEW_ROUTING_KEY
from app.uow import UnitOfWorkFactory
from tests.fakes import NEW_PAYMENT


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


async def test_repositories_share_one_transaction(uow_factory: UnitOfWorkFactory) -> None:
    with pytest.raises(RuntimeError):
        async with uow_factory() as uow:
            payment, _ = await uow.payments.get_or_create(NEW_PAYMENT)
            uow.outbox.add(PAYMENTS_NEW_ROUTING_KEY, {"payment_id": str(payment.id)})
            await uow.outbox.lock_unpublished(limit=10)  # flush the event, too
            raise RuntimeError

    async with uow_factory() as uow:
        assert await uow.payments.get(payment.id) is None
        assert await uow.outbox.lock_unpublished(limit=10) == []


async def test_unit_cannot_be_used_after_its_block(uow_factory: UnitOfWorkFactory) -> None:
    async with uow_factory() as uow:
        pass

    with pytest.raises(AttributeError):
        await uow.payments.get(uuid.uuid4())
