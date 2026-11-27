"""Transaction and outbox: payment and event are written together, published at least once."""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from uuid import UUID

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

import payments.relay as relay_module
from payments import service
from payments.config import Settings
from payments.consumer.app import running_consumer
from payments.consumer.processor import PaymentProcessor
from payments.relay import PublishError, RabbitEventPublisher, connected_publisher, relay_once
from payments.schemas import PaymentCreatedEvent
from tests.support import (
    DLQ,
    MAIN_QUEUE,
    CountingGateway,
    PeekedMessage,
    RecordingWebhook,
    SessionFactory,
    count_rows,
    event_for,
    make_payment,
    outbox_event_ids,
    payment_data,
    peek_queue,
    queue_count,
    scalar,
    wait_delivered,
    wait_queues_empty,
)

pytestmark: pytest.MarkDecorator = pytest.mark.integration


class FailingPublisher:
    async def publish(self, event: PaymentCreatedEvent) -> None:
        raise PublishError("broker did not confirm")


class RecordingPublisher:
    def __init__(self) -> None:
        self.event_ids: list[UUID] = []

    async def publish(self, event: PaymentCreatedEvent) -> None:
        self.event_ids.append(event.event_id)
        await asyncio.sleep(0.001)


async def test_t1_outbox_failure_rolls_back_payment(
    session_factory: SessionFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    injected: RuntimeError = RuntimeError("outbox insert failed")

    async def broken(session: AsyncSession, payment_id: UUID) -> UUID:
        raise injected

    monkeypatch.setattr(service, "insert_outbox_event", broken)

    raised: pytest.ExceptionInfo[RuntimeError]
    with pytest.raises(RuntimeError) as raised:
        await service.create_payment(session_factory, payment_data(), "k-1")

    assert raised.value is injected  # NotImplementedError is a RuntimeError too: demand the injected one

    assert await count_rows(session_factory, "payments") == 0
    assert await count_rows(session_factory, "outbox") == 0


async def test_t2_failed_publish_leaves_event_pending_then_publishes_once(
    session_factory: SessionFactory, mq_settings: Settings
) -> None:
    payment_id: UUID = await make_payment(session_factory)
    event: PaymentCreatedEvent = await event_for(session_factory, payment_id)
    url: str = mq_settings.rabbitmq_url

    assert await relay_once(session_factory, FailingPublisher(), 10) == 0
    assert await scalar(session_factory, "SELECT published_at FROM outbox") is None
    assert await queue_count(url, MAIN_QUEUE) == 0

    publisher: RabbitEventPublisher
    async with connected_publisher(mq_settings) as publisher:
        assert await relay_once(session_factory, publisher, 10) == 1
        assert await scalar(session_factory, "SELECT published_at FROM outbox") is not None
        assert await queue_count(url, MAIN_QUEUE) == 1
        assert await relay_once(session_factory, publisher, 10) == 0
        assert await queue_count(url, MAIN_QUEUE) == 1

    messages: list[PeekedMessage] = await peek_queue(url, MAIN_QUEUE)
    assert [m.message_id for m in messages] == [str(event.event_id)]


async def test_t3_crash_after_publish_gives_duplicate_that_consumer_absorbs(
    session_factory: SessionFactory, mq_settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    payment_id: UUID = await make_payment(session_factory)
    event: PaymentCreatedEvent = await event_for(session_factory, payment_id)
    url: str = mq_settings.rabbitmq_url
    original: Callable[[AsyncSession, Sequence[int]], Awaitable[None]] = relay_module.mark_published
    calls: list[int] = []
    injected: RuntimeError = RuntimeError("crash between confirm and commit")

    async def flaky(session: AsyncSession, outbox_ids: Sequence[int]) -> None:
        calls.append(1)
        if len(calls) == 1:
            raise injected
        await original(session, outbox_ids)

    monkeypatch.setattr(relay_module, "mark_published", flaky)

    publisher: RabbitEventPublisher
    async with connected_publisher(mq_settings) as publisher:
        raised: pytest.ExceptionInfo[RuntimeError]
        with pytest.raises(RuntimeError) as raised:
            await relay_once(session_factory, publisher, 10)
        assert raised.value is injected
        assert await scalar(session_factory, "SELECT published_at FROM outbox") is None
        assert await queue_count(url, MAIN_QUEUE) == 1

        assert await relay_once(session_factory, publisher, 10) == 1
        assert await queue_count(url, MAIN_QUEUE) == 2

    ids: list[str | None] = [m.message_id for m in await peek_queue(url, MAIN_QUEUE)]
    assert ids == [str(event.event_id)] * 2

    gateway: CountingGateway = CountingGateway()
    webhook: RecordingWebhook = RecordingWebhook()
    processor: PaymentProcessor = PaymentProcessor(
        session_factory=session_factory, gateway=gateway, webhook=webhook
    )
    async with running_consumer(mq_settings, processor):
        await wait_delivered(session_factory, payment_id)
        await wait_queues_empty(url, [MAIN_QUEUE])
        await asyncio.sleep(0.5)  # the second copy may still be in flight after the queue looks empty

    assert len(gateway.calls) == 1
    assert len(webhook.calls) == 1
    assert await queue_count(url, DLQ) == 0


async def test_t4_parallel_relays_publish_every_event_exactly_once(
    session_factory: SessionFactory,
) -> None:
    await asyncio.gather(*[make_payment(session_factory, key=f"k-{i}") for i in range(200)])
    publisher: RecordingPublisher = RecordingPublisher()

    async def drain() -> None:
        while await relay_once(session_factory, publisher, 10) > 0:
            pass

    await asyncio.gather(drain(), drain())

    stored: set[UUID] = await outbox_event_ids(session_factory)
    assert len(publisher.event_ids) == 200
    assert len(set(publisher.event_ids)) == 200
    assert set(publisher.event_ids) == stored
    assert await scalar(session_factory, "SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0
