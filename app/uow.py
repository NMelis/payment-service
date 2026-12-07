from collections.abc import Callable
from functools import partial
from typing import Self

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.repositories.outbox import OutboxRepository
from app.repositories.payments import PaymentRepository


class UnitOfWork:
    """A unit of work: repositories sharing one database session and its transaction.

    Changes are saved only by `commit()`; leaving the `async with` block without it rolls
    them back. Get a new unit from the factory for every block, and never share one between
    concurrent tasks.
    """

    payments: PaymentRepository
    outbox: OutboxRepository

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def __aenter__(self) -> Self:
        self._session = self._session_factory()
        self.payments = PaymentRepository(self._session)
        self.outbox = OutboxRepository(self._session)
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self._session.close()  # rolls back whatever was not committed
        # Using the unit after its block would silently open a transaction nobody closes:
        # make that fail loudly instead.
        del self.payments, self.outbox

    async def commit(self) -> None:
        await self._session.commit()


UnitOfWorkFactory = Callable[[], UnitOfWork]


def unit_of_work_factory(session_factory: async_sessionmaker[AsyncSession]) -> UnitOfWorkFactory:
    return partial(UnitOfWork, session_factory)
