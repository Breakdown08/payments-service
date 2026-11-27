import re
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any, ClassVar
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, field_validator

from payments.domain import Currency, PaymentStatus

AMOUNT_TEXT: re.Pattern[str] = re.compile(r"^\d{1,13}(\.\d{1,2})?$")


class PaymentCreate(BaseModel):
    model_config: ClassVar[ConfigDict] = ConfigDict(extra="forbid")

    amount: Annotated[Decimal, Field(gt=0, max_digits=15, decimal_places=2)]
    currency: Currency
    description: Annotated[str, Field(min_length=1, max_length=1000)]
    metadata: dict[str, Any] = Field(default_factory=dict)
    webhook_url: HttpUrl

    @field_validator("amount", mode="before")
    @classmethod
    def amount_text_is_plain_decimal(cls, value: object) -> object:
        if isinstance(value, str) and not AMOUNT_TEXT.fullmatch(value):
            raise ValueError("amount must look like 100 or 100.50")
        return value


class PaymentAccepted(BaseModel):
    payment_id: UUID
    status: PaymentStatus
    created_at: datetime


class PaymentRead(BaseModel):
    payment_id: UUID
    amount: str
    currency: Currency
    description: str
    metadata: dict[str, Any]
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None
    webhook_delivered_at: datetime | None


class PaymentCreatedEvent(BaseModel):
    event_id: UUID
    event_type: str
    payment_id: UUID
    occurred_at: datetime


class WebhookPayload(BaseModel):
    event_id: UUID
    payment_id: UUID
    status: PaymentStatus
    amount: str
    currency: Currency
    processed_at: datetime
