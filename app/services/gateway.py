import asyncio
import random
from dataclasses import dataclass

from app.dto import PaymentDTO
from app.models import PaymentStatus


@dataclass(frozen=True)
class PaymentGatewayEmulator:
    """Stands in for an external payment gateway: slow, and declines some payments."""

    min_delay: float
    max_delay: float
    success_rate: float

    async def charge(self, payment: PaymentDTO) -> PaymentStatus:
        await asyncio.sleep(random.uniform(self.min_delay, self.max_delay))
        if random.random() < self.success_rate:
            return PaymentStatus.SUCCEEDED
        return PaymentStatus.FAILED
