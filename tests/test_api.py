import asyncio
import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.messaging import PAYMENTS_NEW_ROUTING_KEY
from app.models import OutboxEvent, Payment

PAYMENTS_URL = "/api/v1/payments"
PAYLOAD = {
    "amount": "1500.00",
    "currency": "RUB",
    "description": "Order #42",
    "metadata": {"order_id": 42},
    "webhook_url": "https://merchant.example/webhooks/payments",
}


def idempotency_key() -> dict[str, str]:
    return {"Idempotency-Key": str(uuid.uuid4())}


async def count(session_factory: async_sessionmaker, model: type) -> int:
    async with session_factory() as session:
        return await session.scalar(select(func.count()).select_from(model))


async def test_create_payment_stores_payment_and_outbox_event(
    client: AsyncClient, session_factory: async_sessionmaker
) -> None:
    response = await client.post(PAYMENTS_URL, json=PAYLOAD, headers=idempotency_key())

    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "pending"
    assert "Idempotent-Replayed" not in response.headers

    async with session_factory() as session:
        events = (await session.scalars(select(OutboxEvent))).all()
    assert len(events) == 1
    assert events[0].routing_key == PAYMENTS_NEW_ROUTING_KEY
    assert events[0].payload == {"payment_id": body["payment_id"]}
    assert events[0].published_at is None


async def test_repeated_request_returns_the_same_payment(
    client: AsyncClient, session_factory: async_sessionmaker
) -> None:
    headers = idempotency_key()
    first = await client.post(PAYMENTS_URL, json=PAYLOAD, headers=headers)
    # Same amount written differently is the same request.
    second = await client.post(PAYMENTS_URL, json={**PAYLOAD, "amount": 1500}, headers=headers)

    assert second.status_code == 202
    assert second.json() == first.json()
    assert second.headers["Idempotent-Replayed"] == "true"
    assert await count(session_factory, Payment) == 1
    assert await count(session_factory, OutboxEvent) == 1


async def test_reused_key_with_different_body_is_a_conflict(client: AsyncClient) -> None:
    headers = idempotency_key()
    await client.post(PAYMENTS_URL, json=PAYLOAD, headers=headers)

    response = await client.post(PAYMENTS_URL, json={**PAYLOAD, "amount": "1.00"}, headers=headers)

    assert response.status_code == 409


async def test_concurrent_requests_with_one_key_create_one_payment(
    client: AsyncClient, session_factory: async_sessionmaker
) -> None:
    headers = idempotency_key()

    responses = await asyncio.gather(
        *(client.post(PAYMENTS_URL, json=PAYLOAD, headers=headers) for _ in range(10))
    )

    assert {r.status_code for r in responses} == {202}
    assert len({r.json()["payment_id"] for r in responses}) == 1
    assert sum("Idempotent-Replayed" not in r.headers for r in responses) == 1
    assert await count(session_factory, Payment) == 1
    assert await count(session_factory, OutboxEvent) == 1


async def test_idempotency_key_header_is_required(client: AsyncClient) -> None:
    response = await client.post(PAYMENTS_URL, json=PAYLOAD)

    assert response.status_code == 422


@pytest.mark.parametrize(
    "override",
    [
        {"amount": "0"},
        {"amount": "-10.00"},
        {"amount": "10.001"},
        {"currency": "GBP"},
        {"webhook_url": "not-a-url"},
        {"description": ""},
    ],
)
async def test_invalid_payment_is_rejected(client: AsyncClient, override: dict) -> None:
    response = await client.post(
        PAYMENTS_URL, json={**PAYLOAD, **override}, headers=idempotency_key()
    )

    assert response.status_code == 422


async def test_get_payment_returns_details(client: AsyncClient) -> None:
    headers = idempotency_key()
    created = (await client.post(PAYMENTS_URL, json=PAYLOAD, headers=headers)).json()

    response = await client.get(f"{PAYMENTS_URL}/{created['payment_id']}")

    assert response.status_code == 200
    assert response.json() == {
        "id": created["payment_id"],
        "amount": "1500.00",
        "currency": "RUB",
        "description": "Order #42",
        "metadata": {"order_id": 42},
        "status": "pending",
        "idempotency_key": headers["Idempotency-Key"],
        "webhook_url": PAYLOAD["webhook_url"],
        "created_at": created["created_at"],
        "processed_at": None,
    }


async def test_get_unknown_payment_returns_404(client: AsyncClient) -> None:
    response = await client.get(f"{PAYMENTS_URL}/{uuid.uuid4()}")

    assert response.status_code == 404


@pytest.mark.parametrize("auth_headers", [{}, {"X-API-Key": "wrong-key"}])
@pytest.mark.parametrize(
    "method, path", [("POST", PAYMENTS_URL), ("GET", f"{PAYMENTS_URL}/{uuid.uuid4()}")]
)
async def test_endpoints_require_valid_api_key(
    client: AsyncClient, auth_headers: dict, method: str, path: str
) -> None:
    client.headers.pop("X-API-Key")

    response = await client.request(
        method, path, json=PAYLOAD, headers={**idempotency_key(), **auth_headers}
    )

    assert response.status_code == 401
