import uuid

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.dto import NewPaymentDTO, PaymentDTO
from app.enums import PaymentStatus
from app.models import Payment


def _to_dto(payment: Payment) -> PaymentDTO:
    return PaymentDTO(
        id=payment.id,
        idempotency_key=payment.idempotency_key,
        request_hash=payment.request_hash,
        amount=payment.amount,
        currency=payment.currency,
        description=payment.description,
        metadata=payment.meta,  # `metadata` is reserved by SQLAlchemy on models
        webhook_url=payment.webhook_url,
        status=payment.status,
        created_at=payment.created_at,
        processed_at=payment.processed_at,
    )


class PaymentRepository:
    """Data access for payments. Returns DTOs and never commits: the caller owns the transaction."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, payment_id: uuid.UUID) -> PaymentDTO | None:
        # populate_existing: read the stored row even if the session still holds an older copy
        # (identity-map entries live until garbage-collected, so don't depend on timing).
        payment = await self._session.get(Payment, payment_id, populate_existing=True)
        return None if payment is None else _to_dto(payment)

    async def get_or_create(self, new: NewPaymentDTO) -> tuple[PaymentDTO, bool]:
        """Insert a payment unless one with this idempotency key already exists.

        Returns the stored payment and whether this call created it.
        """
        # The unique index decides which of two concurrent requests wins, so there is no
        # check-then-insert race. The loser's INSERT waits for the winner and does nothing.
        created = await self._session.scalar(
            insert(Payment)
            .values(
                idempotency_key=new.idempotency_key,
                request_hash=new.request_hash,
                amount=new.amount,
                currency=new.currency,
                description=new.description,
                meta=new.metadata,
                webhook_url=new.webhook_url,
            )
            .on_conflict_do_nothing(index_elements=[Payment.idempotency_key])
            .returning(Payment)
        )
        if created is not None:
            return _to_dto(created), True
        # READ COMMITTED: each statement takes a fresh snapshot, and ON CONFLICT waited for
        # the winner to commit, so its row is visible here.
        existing = await self._session.execute(
            select(Payment)
            .where(Payment.idempotency_key == new.idempotency_key)
            .execution_options(populate_existing=True)  # see get()
        )
        return _to_dto(existing.scalar_one()), False

    async def set_result_if_pending(
        self, payment_id: uuid.UUID, status: PaymentStatus
    ) -> PaymentDTO:
        """Store the processing result unless the payment is no longer pending.

        The status guard makes a concurrent duplicate delivery a no-op instead of
        overwriting the result of the one that finished first. Returns the stored
        payment, with whichever result won.
        """
        # One round trip when this delivery wins, which is the normal case.
        updated = await self._session.scalar(
            update(Payment)
            .where(Payment.id == payment_id, Payment.status == PaymentStatus.PENDING)
            .values(status=status, processed_at=func.now())
            .returning(Payment)
            .execution_options(synchronize_session=False, populate_existing=True)
        )
        if updated is not None:
            return _to_dto(updated)
        # Lost the race: read the result the other delivery stored.
        stored = await self._session.execute(
            select(Payment)
            .where(Payment.id == payment_id)
            .execution_options(populate_existing=True)  # see get()
        )
        return _to_dto(stored.scalar_one())
