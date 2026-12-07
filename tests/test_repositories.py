import asyncio
from decimal import Decimal

from sqlalchemy.ext.asyncio import async_sessionmaker

from app.dto import NewPaymentDTO
from app.messaging import PAYMENTS_NEW_ROUTING_KEY
from app.models import Currency, PaymentStatus
from app.repositories.outbox import OutboxRepository
from app.repositories.payments import PaymentRepository

NEW_PAYMENT = NewPaymentDTO(
    idempotency_key="key-1",
    request_hash="0" * 64,
    amount=Decimal("10.00"),
    currency=Currency.RUB,
    description="Repository test",
    metadata={"order_id": 1},
    webhook_url="https://merchant.example/webhook",
)


async def test_get_or_create_returns_existing_payment_for_known_key(
    session_factory: async_sessionmaker,
) -> None:
    async with session_factory() as session:
        created, was_created = await PaymentRepository(session).get_or_create(NEW_PAYMENT)
        await session.commit()

    async with session_factory() as session:
        payments = PaymentRepository(session)
        existing, was_created_again = await payments.get_or_create(
            NEW_PAYMENT.model_copy(update={"amount": Decimal("99.00")})
        )
        fetched = await payments.get(created.id)

    assert (was_created, was_created_again) == (True, False)
    assert existing == fetched == created
    assert created.amount == Decimal("10.00")
    assert created.metadata == {"order_id": 1}
    assert created.status == PaymentStatus.PENDING


async def test_result_is_stored_only_while_pending(session_factory: async_sessionmaker) -> None:
    async with session_factory() as session:
        payments = PaymentRepository(session)
        payment, _ = await payments.get_or_create(NEW_PAYMENT)

        first = await payments.set_result_if_pending(payment.id, PaymentStatus.SUCCEEDED)
        second = await payments.set_result_if_pending(payment.id, PaymentStatus.FAILED)

    assert first.status == second.status == PaymentStatus.SUCCEEDED
    assert first.processed_at is not None
    assert payment.status == PaymentStatus.PENDING  # a DTO is a snapshot


async def test_lock_unpublished_skips_events_locked_by_another_transaction(
    session_factory: async_sessionmaker,
) -> None:
    async with session_factory() as session:
        outbox = OutboxRepository(session)
        for number in range(3):
            outbox.add(PAYMENTS_NEW_ROUTING_KEY, {"number": number})
        await session.commit()

    async with session_factory() as first, session_factory() as second:
        first_outbox = OutboxRepository(first)
        first_batch = await first_outbox.lock_unpublished(limit=2)
        # Without SKIP LOCKED this would block on the rows `first` holds: fail, don't hang.
        async with asyncio.timeout(2):
            second_batch = await OutboxRepository(second).lock_unpublished(limit=2)

        assert len(first_batch) == 2
        assert len(second_batch) == 1
        assert {e.id for e in first_batch}.isdisjoint(e.id for e in second_batch)

        await first_outbox.mark_published([first_batch[0].id])
        await first.commit()

    async with session_factory() as session:
        assert len(await OutboxRepository(session).lock_unpublished(limit=10)) == 2
