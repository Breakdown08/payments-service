import asyncio
import logging
import random
from collections.abc import Awaitable, Callable
from decimal import Decimal
from typing import Protocol
from uuid import UUID

from payments.domain import Currency, GatewayOutcome
from payments.logging import log_event

logger: logging.Logger = logging.getLogger(__name__)


class GatewayUnavailableError(Exception):
    pass


class PaymentGateway(Protocol):
    async def charge(
        self, *, payment_id: UUID, amount: Decimal, currency: Currency, idempotency_key: str
    ) -> GatewayOutcome: ...


class EmulatedGateway:
    """Sleeps for a random time, then succeeds with probability `success_rate`. Does not deduplicate."""

    def __init__(
        self,
        *,
        rng: random.Random,
        min_delay_s: float,
        max_delay_s: float,
        success_rate: float,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.rng: random.Random = rng
        self.min_delay_s: float = min_delay_s
        self.max_delay_s: float = max_delay_s
        self.success_rate: float = success_rate
        self.sleep: Callable[[float], Awaitable[None]] = sleep

    async def charge(
        self, *, payment_id: UUID, amount: Decimal, currency: Currency, idempotency_key: str
    ) -> GatewayOutcome:
        log_event(logger, "gateway_charge", payment_id=str(payment_id))
        await self.sleep(self.rng.uniform(self.min_delay_s, self.max_delay_s))
        if self.rng.random() < self.success_rate:
            return GatewayOutcome.SUCCEEDED
        return GatewayOutcome.DECLINED
