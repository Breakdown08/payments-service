from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from uuid import UUID


class Currency(StrEnum):
    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


class PaymentStatus(StrEnum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class GatewayOutcome(StrEnum):
    SUCCEEDED = "succeeded"
    DECLINED = "declined"


type Clock = Callable[[], datetime]


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class PaymentSnapshot:
    id: UUID
    amount: Decimal
    currency: Currency
    status: PaymentStatus
    webhook_url: str
    processed_at: datetime | None
    webhook_delivered_at: datetime | None
