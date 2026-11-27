"""Consumer on a real RabbitMQ: TTL retry, DLQ after max_attempts, rollback of a failed step."""

from collections.abc import Awaitable, Callable
from datetime import datetime
from uuid import UUID

import pytest
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from payments.config import Settings
from payments.consumer.app import running_consumer
from payments.consumer.processor import PaymentProcessor
from payments.domain import PaymentStatus
from payments.relay import RabbitEventPublisher, connected_publisher, relay_once
from payments.schemas import PaymentCreatedEvent
from tests.support import (
    DLQ,
    MAIN_QUEUE,
    RETRY_QUEUES,
    CountingGateway,
    PeekedMessage,
    RecordingWebhook,
    SessionFactory,
    event_for,
    eventually,
    make_payment,
    payment_row,
    peek_queue,
    queue_count,
    wait_delivered,
    wait_queues_empty,
)

pytestmark: pytest.MarkDecorator = pytest.mark.integration


async def publish_pending(settings: Settings, sf: SessionFactory) -> None:
    publisher: RabbitEventPublisher
    async with connected_publisher(settings) as publisher:
        assert await relay_once(sf, publisher, 10) == 1


async def test_t10_webhook_failures_retry_with_growing_delay_then_succeed(
    session_factory: SessionFactory, mq_settings: Settings
) -> None:
    payment_id: UUID = await make_payment(session_factory)
    gateway: CountingGateway = CountingGateway()
    webhook: RecordingWebhook = RecordingWebhook(fail_on={1, 2})
    processor: PaymentProcessor = PaymentProcessor(
        session_factory=session_factory, gateway=gateway, webhook=webhook
    )

    async with running_consumer(mq_settings, processor):
        await publish_pending(mq_settings, session_factory)
        await wait_delivered(session_factory, payment_id)
        await wait_queues_empty(mq_settings.rabbitmq_url, [MAIN_QUEUE, DLQ, *RETRY_QUEUES])

    t1: float
    t2: float
    t3: float
    t1, t2, t3 = webhook.times
    assert len(webhook.calls) == 3
    assert len(gateway.calls) == 1
    assert t2 - t1 >= 0.3
    assert t3 - t2 >= 0.6
    assert t3 - t2 > t2 - t1


async def test_t11_exhausted_attempts_go_to_dlq_with_outcome_kept(
    session_factory: SessionFactory, mq_settings: Settings
) -> None:
    payment_id: UUID = await make_payment(session_factory)
    event: PaymentCreatedEvent = await event_for(session_factory, payment_id)
    gateway: CountingGateway = CountingGateway()
    webhook: RecordingWebhook = RecordingWebhook(always_fail=True)
    processor: PaymentProcessor = PaymentProcessor(
        session_factory=session_factory, gateway=gateway, webhook=webhook
    )
    url: str = mq_settings.rabbitmq_url

    async with running_consumer(mq_settings, processor):
        await publish_pending(mq_settings, session_factory)

        async def dead_lettered() -> bool:
            return await queue_count(url, DLQ) == 1

        await eventually(dead_lettered, what="one message in the DLQ")
        await wait_queues_empty(url, [MAIN_QUEUE, *RETRY_QUEUES])

    dead: list[PeekedMessage] = await peek_queue(url, DLQ)
    assert len(dead) == 1
    assert dead[0].headers["x-attempt"] == 3
    assert dead[0].headers["x-last-error"]
    assert PaymentCreatedEvent.model_validate_json(dead[0].body).event_id == event.event_id
    assert len(webhook.calls) == 3
    assert len(gateway.calls) == 1
    row: dict[str, object] = await payment_row(session_factory, payment_id)
    assert row["status"] == "succeeded"
    assert row["processed_at"] is not None
    assert row["webhook_delivered_at"] is None


async def test_t13_db_failure_while_saving_outcome_rolls_back_and_retries(
    session_factory: SessionFactory, mq_settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    payment_id: UUID = await make_payment(session_factory)
    gateway: CountingGateway = CountingGateway()
    webhook: RecordingWebhook = RecordingWebhook()
    processor: PaymentProcessor = PaymentProcessor(
        session_factory=session_factory, gateway=gateway, webhook=webhook
    )
    original: Callable[[AsyncSession, UUID, PaymentStatus, datetime], Awaitable[None]] = (
        processor.save_outcome
    )
    attempts: list[int] = []

    async def flaky(
        session: AsyncSession, payment_id: UUID, status: PaymentStatus, processed_at: datetime
    ) -> None:
        attempts.append(1)
        if len(attempts) == 1:
            raise OperationalError("UPDATE payments", {}, ConnectionError())
        await original(session, payment_id, status, processed_at)

    monkeypatch.setattr(processor, "save_outcome", flaky)

    async with running_consumer(mq_settings, processor):
        await publish_pending(mq_settings, session_factory)
        await wait_delivered(session_factory, payment_id)
        await wait_queues_empty(mq_settings.rabbitmq_url, [MAIN_QUEUE, *RETRY_QUEUES])

    row: dict[str, object] = await payment_row(session_factory, payment_id)
    assert row["status"] in ("succeeded", "failed")
    assert len(webhook.calls) == 1
    assert await queue_count(mq_settings.rabbitmq_url, DLQ) == 0
    # the rolled-back transaction makes the gateway run again: the window documented in the spec
    assert len(gateway.calls) == 2
