"""Known limits of the design as strict xfail tests: they document a gap and fail loudly once it is closed."""

import asyncio
import time
from uuid import UUID

import pytest

from payments.consumer.processor import PaymentProcessor, ProcessResult
from payments.consumer.webhook import WebhookSender
from payments.schemas import PaymentCreatedEvent, WebhookPayload
from tests.support import CountingGateway, SessionFactory, event_for, make_payment

pytestmark: pytest.MarkDecorator = pytest.mark.integration

GATE_TIMEOUT_S: float = 2.0


class GatedWebhook:
    """The first send waits for a second one (or a timeout), so two handlers overlap in `notify`."""

    def __init__(self) -> None:
        self.calls: list[tuple[float, WebhookPayload]] = []
        self.second_arrived: asyncio.Event = asyncio.Event()

    async def send(self, url: str, payload: WebhookPayload) -> None:
        self.calls.append((time.monotonic(), payload))
        if len(self.calls) == 1:
            try:
                await asyncio.wait_for(self.second_arrived.wait(), GATE_TIMEOUT_S)
            except TimeoutError:
                pass  # no overlap happened: the duplicate was held back, which is the fixed behaviour
        else:
            self.second_arrived.set()


@pytest.mark.xfail(
    strict=True,
    reason=(
        "Known limit: the per-payment lock lives in one consumer process. Two consumer processes handling "
        "duplicates of one event can both pass `settle` before either commits `webhook_delivered_at`, so the "
        "webhook is sent twice. The task requires a single consumer; see README, Delivery semantics."
    ),
)
async def test_two_consumer_processes_send_duplicate_webhook(session_factory: SessionFactory) -> None:
    payment_id: UUID = await make_payment(session_factory)
    event: PaymentCreatedEvent = await event_for(session_factory, payment_id)
    gateway: CountingGateway = CountingGateway()
    webhook: GatedWebhook = GatedWebhook()
    sender: WebhookSender = webhook
    # Two processors stand for two consumer processes: each has its own in-process locks.
    sf: SessionFactory = session_factory
    first: PaymentProcessor = PaymentProcessor(session_factory=sf, gateway=gateway, webhook=sender)
    second: PaymentProcessor = PaymentProcessor(session_factory=sf, gateway=gateway, webhook=sender)

    first_run: asyncio.Task[ProcessResult] = asyncio.create_task(first.handle(event))
    deadline: float = time.monotonic() + 5.0
    while not webhook.calls:  # the first handler has charged, committed the outcome and is inside `notify`
        assert time.monotonic() < deadline, "first handler never reached notify"
        await asyncio.sleep(0.01)
    await second.handle(event)
    await first_run

    assert len(gateway.calls) == 1  # the row lock keeps the gateway call single even across processes
    assert len(webhook.calls) == 1  # fails today: both processes deliver the webhook
