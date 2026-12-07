import asyncio
import inspect
import json
import time
import uuid
from collections.abc import Awaitable, Callable
from decimal import Decimal
from typing import Any

import httpx
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.dto import NewPaymentDTO, PaymentDTO
from app.enums import Currency, PaymentStatus
from app.models import Payment

WEBHOOK_URL = "https://merchant.example/webhooks/payments"
WAIT_TIMEOUT = 5  # seconds

StartConsumer = Callable[..., Awaitable[None]]  # the `start_consumer` fixture

NEW_PAYMENT = NewPaymentDTO(  # a sample for repository tests
    idempotency_key="key-1",
    request_hash="0" * 64,
    amount=Decimal("10.00"),
    currency=Currency.RUB,
    description="Repository test",
    metadata={"order_id": 1},
    webhook_url="https://merchant.example/webhook",
)


class FakeGateway:
    """Returns the given outcomes in order and counts the charges."""

    def __init__(self, *outcomes: PaymentStatus, delay: float = 0) -> None:
        self.outcomes = list(outcomes)
        self.delay = delay
        self.calls = 0

    async def charge(self, payment: PaymentDTO) -> PaymentStatus:
        self.calls += 1
        outcome = self.outcomes[min(self.calls, len(self.outcomes)) - 1]
        await asyncio.sleep(self.delay)
        return outcome


class WebhookReceiver:
    """Merchant endpoint stub: records webhooks, then answers with the queued responses
    (a status code, or an exception to raise, such as a connection error), then 200."""

    def __init__(self) -> None:
        self.responses: list[int | httpx.HTTPError] = []
        self.received: list[tuple[float, dict[str, Any]]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        assert str(request.url) == WEBHOOK_URL
        self.received.append((time.monotonic(), json.loads(request.content)))
        response = self.responses.pop(0) if self.responses else 200
        if isinstance(response, httpx.HTTPError):
            raise response
        return httpx.Response(response)

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self.handle))

    @property
    def payloads(self) -> list[dict[str, Any]]:
        return [payload for _, payload in self.received]


async def create_pending_payment(session_factory: async_sessionmaker) -> uuid.UUID:
    payment = Payment(
        amount=Decimal("100.00"),
        currency=Currency.USD,
        description="Test payment",
        meta={},
        idempotency_key=str(uuid.uuid4()),
        request_hash="0" * 64,
        webhook_url=WEBHOOK_URL,
    )
    async with session_factory() as session:
        session.add(payment)
        await session.commit()
    return payment.id


async def wait_until(condition: Callable[[], bool | Awaitable[bool]]) -> None:
    async with asyncio.timeout(WAIT_TIMEOUT):
        while True:
            result = condition()
            if inspect.isawaitable(result):
                result = await result
            if result:
                return
            await asyncio.sleep(0.02)
