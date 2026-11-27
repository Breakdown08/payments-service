import hashlib
import json
import uuid
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.dml import ReturningInsert

from payments.domain import Currency, PaymentStatus, utc_now
from payments.models import OutboxEvent, Payment
from payments.schemas import PaymentCreate, PaymentCreatedEvent, PaymentRead

EVENT_PAYMENT_CREATED: str = "payment.created"


@dataclass(frozen=True)
class CreatePaymentResult:
    payment_id: UUID
    status: PaymentStatus
    created_at: datetime
    created: bool


class IdempotencyConflictError(Exception):
    pass


def format_amount(amount: Decimal) -> str:
    return f"{amount:.2f}"


def request_hash(data: PaymentCreate) -> str:
    canonical: str = json.dumps(
        {
            "amount": format_amount(data.amount),
            "currency": data.currency.value,
            "description": data.description,
            "metadata": data.metadata,
            "webhook_url": str(data.webhook_url),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


async def create_payment(
    session_factory: async_sessionmaker[AsyncSession], data: PaymentCreate, idempotency_key: str
) -> CreatePaymentResult:
    digest: str = request_hash(data)
    session: AsyncSession
    async with session_factory() as session, session.begin():
        payment_id: UUID | None = await insert_payment(session, data, idempotency_key, digest)
        if payment_id is not None:
            await insert_outbox_event(session, payment_id)
            created_at: datetime = (
                await session.execute(select(Payment.created_at).where(Payment.id == payment_id))
            ).scalar_one()
            return CreatePaymentResult(payment_id, PaymentStatus.PENDING, created_at, created=True)
        existing: Payment = (
            await session.execute(select(Payment).where(Payment.idempotency_key == idempotency_key))
        ).scalar_one()
        if existing.request_hash != digest:
            raise IdempotencyConflictError(idempotency_key)
        return CreatePaymentResult(
            existing.id, PaymentStatus(existing.status), existing.created_at, created=False
        )


async def insert_payment(
    session: AsyncSession, data: PaymentCreate, idempotency_key: str, request_hash: str
) -> UUID | None:
    statement: ReturningInsert[tuple[UUID]] = (
        insert(Payment)
        .values(
            id=uuid.uuid7(),
            amount=data.amount,
            currency=data.currency.value,
            description=data.description,
            metadata_=data.metadata,
            idempotency_key=idempotency_key,
            request_hash=request_hash,
            webhook_url=str(data.webhook_url),
        )
        .on_conflict_do_nothing(index_elements=[Payment.idempotency_key])
        .returning(Payment.id)
    )
    inserted: UUID | None = (await session.execute(statement)).scalar_one_or_none()
    return inserted


async def insert_outbox_event(session: AsyncSession, payment_id: UUID) -> UUID:
    event: PaymentCreatedEvent = PaymentCreatedEvent(
        event_id=uuid.uuid7(), event_type=EVENT_PAYMENT_CREATED, payment_id=payment_id, occurred_at=utc_now()
    )
    session.add(
        OutboxEvent(
            event_id=event.event_id,
            event_type=event.event_type,
            aggregate_id=payment_id,
            payload=event.model_dump(mode="json"),
        )
    )
    await session.flush()
    return event.event_id


async def get_payment(
    session_factory: async_sessionmaker[AsyncSession], payment_id: UUID
) -> PaymentRead | None:
    session: AsyncSession
    async with session_factory() as session:
        row: Payment | None = (
            await session.execute(select(Payment).where(Payment.id == payment_id))
        ).scalar_one_or_none()
    if row is None:
        return None
    return PaymentRead(
        payment_id=row.id,
        amount=format_amount(row.amount),
        currency=Currency(row.currency),
        description=row.description,
        metadata=row.metadata_,
        status=PaymentStatus(row.status),
        idempotency_key=row.idempotency_key,
        webhook_url=row.webhook_url,
        created_at=row.created_at,
        processed_at=row.processed_at,
        webhook_delivered_at=row.webhook_delivered_at,
    )
