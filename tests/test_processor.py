"""PaymentProcessor against a real PostgreSQL: crash windows and redelivery of the same event."""

from uuid import UUID

import pytest

from payments.consumer.processor import PaymentProcessor, ProcessResult
from payments.domain import GatewayOutcome, PaymentSnapshot
from payments.schemas import PaymentCreatedEvent
from tests.support import (
    CountingGateway,
    RecordingWebhook,
    SessionFactory,
    SimulatedCrash,
    event_for,
    make_payment,
    payment_row,
)

pytestmark: pytest.MarkDecorator = pytest.mark.integration


async def setup_event(
    sf: SessionFactory, outcome: GatewayOutcome = GatewayOutcome.SUCCEEDED
) -> tuple[PaymentProcessor, CountingGateway, RecordingWebhook, PaymentCreatedEvent]:
    payment_id: UUID = await make_payment(sf)
    gateway: CountingGateway = CountingGateway(outcome)
    webhook: RecordingWebhook = RecordingWebhook()
    processor: PaymentProcessor = PaymentProcessor(session_factory=sf, gateway=gateway, webhook=webhook)
    return processor, gateway, webhook, await event_for(sf, payment_id)


async def test_t8_crash_before_webhook_keeps_outcome_and_retry_does_not_recharge(
    session_factory: SessionFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    processor: PaymentProcessor
    gateway: CountingGateway
    webhook: RecordingWebhook
    event: PaymentCreatedEvent
    processor, gateway, webhook, event = await setup_event(session_factory)

    async def crash(payment: PaymentSnapshot) -> None:
        raise SimulatedCrash

    patch: pytest.MonkeyPatch
    with monkeypatch.context() as patch:
        patch.setattr(processor, "notify", crash)
        with pytest.raises(SimulatedCrash):
            await processor.handle(event)

    row: dict[str, object] = await payment_row(session_factory, event.payment_id)
    assert row["status"] in ("succeeded", "failed")
    assert row["processed_at"] is not None
    assert row["webhook_delivered_at"] is None
    assert len(gateway.calls) == 1

    assert await processor.handle(event) == ProcessResult.DELIVERED

    row = await payment_row(session_factory, event.payment_id)
    assert len(gateway.calls) == 1
    assert len(webhook.calls) == 1
    assert webhook.calls[0][1].status == row["status"]
    assert row["webhook_delivered_at"] is not None


async def test_t9_redelivered_event_after_success_does_nothing(session_factory: SessionFactory) -> None:
    processor: PaymentProcessor
    gateway: CountingGateway
    webhook: RecordingWebhook
    event: PaymentCreatedEvent
    processor, gateway, webhook, event = await setup_event(session_factory)

    assert await processor.handle(event) == ProcessResult.DELIVERED
    assert await processor.handle(event) == ProcessResult.ALREADY_DELIVERED

    assert len(gateway.calls) == 1
    assert len(webhook.calls) == 1


async def test_t12_declined_payment_is_a_business_outcome_not_an_error(
    session_factory: SessionFactory,
) -> None:
    processor: PaymentProcessor
    gateway: CountingGateway
    webhook: RecordingWebhook
    event: PaymentCreatedEvent
    processor, gateway, webhook, event = await setup_event(session_factory, GatewayOutcome.DECLINED)

    assert await processor.handle(event) == ProcessResult.DELIVERED

    row: dict[str, object] = await payment_row(session_factory, event.payment_id)
    assert row["status"] == "failed"
    assert row["processed_at"] is not None
    assert row["webhook_delivered_at"] is not None
    assert len(webhook.calls) == 1
    assert webhook.calls[0][1].status == "failed"
