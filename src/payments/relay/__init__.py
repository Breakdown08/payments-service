import asyncio
import logging
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from typing import Protocol

from faststream.rabbit import Channel, RabbitBroker
from pamqp.commands import Basic
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from payments.config import Settings
from payments.consumer.topology import MAIN_EXCHANGE, MAIN_ROUTING_KEY, declare_topology
from payments.db import create_engine_and_sessionmaker
from payments.logging import log_event
from payments.models import OutboxEvent
from payments.schemas import PaymentCreatedEvent

logger: logging.Logger = logging.getLogger(__name__)

PUBLISH_TIMEOUT_S: float = 10.0


class PublishError(Exception):
    pass


class EventPublisher(Protocol):
    async def publish(self, event: PaymentCreatedEvent) -> None: ...


class RabbitEventPublisher:
    def __init__(self, broker: RabbitBroker) -> None:
        self.broker: RabbitBroker = broker

    async def publish(self, event: PaymentCreatedEvent) -> None:
        """Returns only when the broker confirmed the message; anything else is a PublishError."""
        try:
            result: object = await self.broker.publish(
                event.model_dump(mode="json"),
                exchange=MAIN_EXCHANGE,
                routing_key=MAIN_ROUTING_KEY,
                mandatory=True,
                persist=True,
                message_id=str(event.event_id),
                content_type="application/json",
                timeout=PUBLISH_TIMEOUT_S,
            )
        except Exception as exc:
            raise PublishError(f"{type(exc).__name__}: {exc}") from exc
        if not isinstance(result, Basic.Ack):
            raise PublishError(f"broker did not confirm the message: {result!r}")


@asynccontextmanager
async def connected_publisher(settings: Settings) -> AsyncGenerator[RabbitEventPublisher]:
    broker: RabbitBroker = RabbitBroker(
        settings.rabbitmq_url, default_channel=Channel(publisher_confirms=True, on_return_raises=True)
    )
    await broker.start()
    try:
        await declare_topology(broker, settings)
        yield RabbitEventPublisher(broker)
    finally:
        await broker.stop()


async def relay_once(
    session_factory: async_sessionmaker[AsyncSession], publisher: EventPublisher, batch_size: int
) -> int:
    session: AsyncSession
    async with session_factory() as session, session.begin():
        rows: Sequence[OutboxEvent] = (
            (
                await session.execute(
                    select(OutboxEvent)
                    .where(OutboxEvent.published_at.is_(None))
                    .order_by(OutboxEvent.id)
                    .limit(batch_size)
                    .with_for_update(skip_locked=True)
                )
            )
            .scalars()
            .all()
        )
        confirmed: list[int] = []
        row: OutboxEvent
        for row in rows:
            try:
                await publisher.publish(PaymentCreatedEvent.model_validate(row.payload))
            except Exception as exc:
                log_event(
                    logger,
                    "outbox_publish_failed",
                    level=logging.WARNING,
                    error=f"{type(exc).__name__}: {exc}",
                )
                break
            confirmed.append(row.id)
        if confirmed:
            await mark_published(session, confirmed)
    if confirmed:
        log_event(logger, "outbox_published", count=len(confirmed))
    return len(confirmed)


async def mark_published(session: AsyncSession, outbox_ids: Sequence[int]) -> None:
    await session.execute(
        update(OutboxEvent).where(OutboxEvent.id.in_(outbox_ids)).values(published_at=func.now())
    )


async def run_relay(settings: Settings) -> None:
    engine: AsyncEngine
    session_factory: async_sessionmaker[AsyncSession]
    engine, session_factory = create_engine_and_sessionmaker(settings)
    publisher: RabbitEventPublisher
    try:
        async with connected_publisher(settings) as publisher:
            while True:
                published: int = 0
                try:
                    published = await relay_once(session_factory, publisher, settings.relay_batch_size)
                except Exception as exc:
                    log_event(
                        logger, "relay_failed", level=logging.ERROR, error=f"{type(exc).__name__}: {exc}"
                    )
                if published == 0:
                    await asyncio.sleep(settings.relay_poll_interval_s)
    finally:
        await engine.dispose()
