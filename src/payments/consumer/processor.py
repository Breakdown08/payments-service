import asyncio
import logging
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments.consumer.gateway import PaymentGateway
from payments.consumer.webhook import WebhookSender, webhook_event_id
from payments.domain import Clock, Currency, GatewayOutcome, PaymentSnapshot, PaymentStatus, utc_now
from payments.logging import log_event
from payments.models import Payment
from payments.schemas import PaymentCreatedEvent, WebhookPayload
from payments.service import format_amount

logger: logging.Logger = logging.getLogger(__name__)


class ProcessResult(StrEnum):
    DELIVERED = "delivered"
    ALREADY_DELIVERED = "already_delivered"


class PaymentNotFoundError(Exception):
    pass


class PaymentProcessor:
    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        gateway: PaymentGateway,
        webhook: WebhookSender,
        clock: Clock = utc_now,
    ) -> None:
        self.session_factory: async_sessionmaker[AsyncSession] = session_factory
        self.gateway: PaymentGateway = gateway
        self.webhook: WebhookSender = webhook
        self.clock: Clock = clock
        self.locks: dict[UUID, asyncio.Lock] = {}
        self.waiting: dict[UUID, int] = {}

    async def handle(self, event: PaymentCreatedEvent) -> ProcessResult:
        """Duplicates of one event in this process run one after another.

        The row lock of `settle` already makes the gateway call happen once. Without this lock a duplicate
        could pass `settle` between the first handler's `settle` and `mark_delivered` and send the webhook
        a second time.
        """
        lock: asyncio.Lock = self.locks.setdefault(event.payment_id, asyncio.Lock())
        self.waiting[event.payment_id] = self.waiting.get(event.payment_id, 0) + 1
        try:
            async with lock:
                return await self.process(event)
        finally:
            self.waiting[event.payment_id] -= 1
            if self.waiting[event.payment_id] == 0:
                del self.waiting[event.payment_id]
                del self.locks[event.payment_id]

    async def process(self, event: PaymentCreatedEvent) -> ProcessResult:
        # A lost broker connection cancels in-flight handlers. Shielded, a settle that has already called the
        # gateway still commits the outcome, so the redelivery finds it final instead of charging again.
        snapshot: PaymentSnapshot | None = await asyncio.shield(self.settle(event.payment_id))
        if snapshot is None:
            return ProcessResult.ALREADY_DELIVERED
        await self.notify(snapshot)
        await self.mark_delivered(event.payment_id)
        return ProcessResult.DELIVERED

    async def settle(self, payment_id: UUID) -> PaymentSnapshot | None:
        """Charges at most once: the row lock is held until the outcome is committed."""
        session: AsyncSession
        async with self.session_factory() as session, session.begin():
            payment: Payment | None = (
                await session.execute(select(Payment).where(Payment.id == payment_id).with_for_update())
            ).scalar_one_or_none()
            if payment is None:
                raise PaymentNotFoundError(str(payment_id))
            if payment.webhook_delivered_at is not None:
                return None
            status: PaymentStatus = PaymentStatus(payment.status)
            processed_at: datetime | None = payment.processed_at
            if status is PaymentStatus.PENDING:
                outcome: GatewayOutcome = await self.gateway.charge(
                    payment_id=payment.id,
                    amount=payment.amount,
                    currency=Currency(payment.currency),
                    idempotency_key=str(payment.id),
                )
                status = (
                    PaymentStatus.SUCCEEDED if outcome is GatewayOutcome.SUCCEEDED else PaymentStatus.FAILED
                )
                processed_at = self.clock()
                await self.save_outcome(session, payment.id, status, processed_at)
                log_event(logger, "payment_settled", payment_id=str(payment.id), status=status.value)
            return PaymentSnapshot(
                id=payment.id,
                amount=payment.amount,
                currency=Currency(payment.currency),
                status=status,
                webhook_url=payment.webhook_url,
                processed_at=processed_at,
                webhook_delivered_at=None,
            )

    async def save_outcome(
        self, session: AsyncSession, payment_id: UUID, status: PaymentStatus, processed_at: datetime
    ) -> None:
        await session.execute(
            update(Payment)
            .where(Payment.id == payment_id, Payment.status == PaymentStatus.PENDING.value)
            .values(status=status.value, processed_at=processed_at)
        )

    async def notify(self, payment: PaymentSnapshot) -> None:
        assert payment.processed_at is not None
        payload: WebhookPayload = WebhookPayload(
            event_id=webhook_event_id(payment.id, payment.status),
            payment_id=payment.id,
            status=payment.status,
            amount=format_amount(payment.amount),
            currency=payment.currency,
            processed_at=payment.processed_at,
        )
        await self.webhook.send(payment.webhook_url, payload)

    async def mark_delivered(self, payment_id: UUID) -> None:
        session: AsyncSession
        async with self.session_factory() as session, session.begin():
            await session.execute(
                update(Payment)
                .where(Payment.id == payment_id, Payment.webhook_delivered_at.is_(None))
                .values(webhook_delivered_at=self.clock())
            )
        log_event(logger, "webhook_delivered", payment_id=str(payment_id))
