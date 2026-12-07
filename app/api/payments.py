import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Response, status

from app.api.dependencies import SessionDep, verify_api_key
from app.repositories.payments import PaymentRepository
from app.schemas import PaymentAccepted, PaymentCreate, PaymentRead
from app.services.payments import IdempotencyConflictError, create_payment

router = APIRouter(
    prefix="/api/v1/payments",
    tags=["payments"],
    dependencies=[Depends(verify_api_key)],
    responses={status.HTTP_401_UNAUTHORIZED: {"description": "Invalid or missing API key"}},
)


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    responses={status.HTTP_409_CONFLICT: {"description": "Idempotency key reused"}},
)
async def create_payment_endpoint(
    data: PaymentCreate,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=255)],
    session: SessionDep,
    response: Response,
) -> PaymentAccepted:
    try:
        payment, created = await create_payment(session, data.to_dto(idempotency_key))
    except IdempotencyConflictError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Idempotency-Key was already used with a different request body",
        ) from None
    if not created:
        response.headers["Idempotent-Replayed"] = "true"
    return PaymentAccepted(
        payment_id=payment.id, status=payment.status, created_at=payment.created_at
    )


@router.get("/{payment_id}", responses={status.HTTP_404_NOT_FOUND: {}})
async def get_payment_endpoint(payment_id: uuid.UUID, session: SessionDep) -> PaymentRead:
    payment = await PaymentRepository(session).get(payment_id)
    if payment is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found")
    return PaymentRead.model_validate(payment)
