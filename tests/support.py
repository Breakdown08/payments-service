"""Fakes and helpers shared by the tests: gateway and webhook doubles, DB and RabbitMQ probes."""

import asyncio
import json
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Collection
from contextlib import asynccontextmanager
from dataclasses import dataclass
from decimal import Decimal
from typing import Any
from uuid import UUID

import aio_pika
import httpx
from aio_pika.abc import AbstractConnection, AbstractIncomingMessage
from fastapi import FastAPI
from faststream.rabbit import RabbitBroker
from sqlalchemy import Result, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments import service
from payments.api import create_app
from payments.config import Settings
from payments.consumer.topology import declare_topology
from payments.consumer.webhook import WebhookDeliveryError
from payments.domain import Currency, GatewayOutcome
from payments.schemas import PaymentCreate, PaymentCreatedEvent, WebhookPayload

type SessionFactory = async_sessionmaker[AsyncSession]

MAIN_QUEUE: str = "payments.new"
RETRY_QUEUES: list[str] = ["payments.new.retry.1", "payments.new.retry.2"]
DLQ: str = "payments.new.dlq"
ALL_QUEUES: list[str] = [MAIN_QUEUE, *RETRY_QUEUES, "payments.new.retry.3", "payments.new.retry.4", DLQ]
ALL_EXCHANGES: list[str] = ["payments", "payments.retry", "payments.dlx"]
API_KEY_HEADER: dict[str, str] = {"X-API-Key": "test-key"}
HOOK_URL: str = "http://webhook-sink:8080/webhook"


class SimulatedCrash(Exception):
    """A process dying mid-handler: not a retryable error, nobody is expected to catch it."""


class CountingGateway:
    def __init__(self, outcome: GatewayOutcome = GatewayOutcome.SUCCEEDED) -> None:
        self.outcome: GatewayOutcome = outcome
        self.calls: list[UUID] = []

    async def charge(
        self, *, payment_id: UUID, amount: Decimal, currency: Currency, idempotency_key: str
    ) -> GatewayOutcome:
        self.calls.append(payment_id)
        return self.outcome


class RecordingWebhook:
    """Records every call (also the failing ones) with a monotonic timestamp."""

    def __init__(self, fail_on: Collection[int] = (), always_fail: bool = False) -> None:
        self.fail_on: Collection[int] = fail_on
        self.always_fail: bool = always_fail
        self.calls: list[tuple[float, WebhookPayload]] = []

    async def send(self, url: str, payload: WebhookPayload) -> None:
        self.calls.append((time.monotonic(), payload))
        if self.always_fail or len(self.calls) in self.fail_on:
            raise WebhookDeliveryError(f"simulated failure of call {len(self.calls)}")

    @property
    def times(self) -> list[float]:
        return [t for t, _ in self.calls]


async def eventually(check: Callable[[], Awaitable[bool]], *, what: str, timeout_s: float = 15.0) -> None:
    deadline: float = time.monotonic() + timeout_s
    while not await check():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for: {what}")
        await asyncio.sleep(0.05)


# ---- database ----


async def scalar(sf: SessionFactory, sql: str, **params: object) -> object:
    session: AsyncSession
    async with sf() as session:
        return (await session.execute(text(sql), params)).scalar()


async def count_rows(sf: SessionFactory, table: str) -> int:
    value: object = await scalar(sf, f"SELECT count(*) FROM {table}")
    assert isinstance(value, int)
    return value


async def outbox_event_ids(sf: SessionFactory) -> set[UUID]:
    session: AsyncSession
    async with sf() as session:
        return {row[0] for row in (await session.execute(text("SELECT event_id FROM outbox"))).all()}


async def payment_row(sf: SessionFactory, payment_id: UUID) -> dict[str, object]:
    session: AsyncSession
    async with sf() as session:
        result: Result[Any] = await session.execute(
            text("SELECT status, amount, processed_at, webhook_delivered_at FROM payments WHERE id = :id"),
            {"id": payment_id},
        )
        return dict(result.mappings().one())


async def wait_delivered(sf: SessionFactory, payment_id: UUID) -> None:
    async def delivered() -> bool:
        return (await payment_row(sf, payment_id))["webhook_delivered_at"] is not None

    await eventually(delivered, what="webhook_delivered_at to be set")


def payment_data(amount: str = "100.50") -> PaymentCreate:
    return PaymentCreate.model_validate(
        {
            "amount": amount,
            "currency": "RUB",
            "description": "Order 42",
            "metadata": {"order_id": 42},
            "webhook_url": HOOK_URL,
        }
    )


async def make_payment(sf: SessionFactory, key: str = "k-1", amount: str = "100.50") -> UUID:
    result: service.CreatePaymentResult = await service.create_payment(sf, payment_data(amount), key)
    return result.payment_id


async def event_for(sf: SessionFactory, payment_id: UUID) -> PaymentCreatedEvent:
    raw: object = await scalar(sf, "SELECT payload::text FROM outbox WHERE aggregate_id = :id", id=payment_id)
    assert isinstance(raw, str)
    return PaymentCreatedEvent.model_validate_json(raw)


# ---- HTTP ----


@asynccontextmanager
async def api_client(settings: Settings) -> AsyncGenerator[httpx.AsyncClient]:
    app: FastAPI = create_app(settings)
    client: httpx.AsyncClient
    async with app.router.lifespan_context(app):  # lifespan only disposes the engine on exit
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            yield client


def post_body(amount_json: str = '"100.00"', omit: str | None = None, **overrides: object) -> str:
    """Raw JSON body; `amount_json` is inserted verbatim so tests can send exact JSON numbers."""
    rest: dict[str, object] = {
        "currency": "RUB",
        "description": "Order 42",
        "metadata": {"order_id": 42},
        "webhook_url": HOOK_URL,
    }
    rest.update(overrides)
    if omit is not None:
        del rest[omit]
    return '{"amount": ' + amount_json + ", " + json.dumps(rest)[1:]


# ---- RabbitMQ ----


async def reset_topology(settings: Settings) -> None:
    """Delete every queue and exchange of the service, then declare them again."""
    connection: AbstractConnection = await aio_pika.connect(settings.rabbitmq_url)
    async with connection:
        channel: aio_pika.abc.AbstractChannel = await connection.channel()
        name: str
        for name in ALL_QUEUES:
            await channel.queue_delete(name)
        for name in ALL_EXCHANGES:
            await channel.exchange_delete(name)
    broker: RabbitBroker = RabbitBroker(settings.rabbitmq_url)
    await broker.start()
    try:
        await declare_topology(broker, settings)
    finally:
        await broker.stop()


async def queue_count(url: str, name: str) -> int:
    connection: AbstractConnection = await aio_pika.connect(url)
    async with connection:
        channel: aio_pika.abc.AbstractChannel = await connection.channel()
        queue: aio_pika.abc.AbstractQueue = await channel.declare_queue(name, passive=True)
        return queue.declaration_result.message_count or 0


async def wait_queues_empty(url: str, names: list[str]) -> None:
    async def empty() -> bool:
        counts: list[int] = [await queue_count(url, n) for n in names]
        return not any(counts)

    await eventually(empty, what=f"queues {names} to be empty")


@dataclass(frozen=True)
class PeekedMessage:
    message_id: str | None
    body: bytes
    headers: dict[str, object]


async def peek_queue(url: str, name: str) -> list[PeekedMessage]:
    """Read every message without acking: closing the channel puts them back."""
    found: list[PeekedMessage] = []
    connection: AbstractConnection = await aio_pika.connect(url)
    async with connection:
        channel: aio_pika.abc.AbstractChannel = await connection.channel()
        queue: aio_pika.abc.AbstractQueue = await channel.declare_queue(name, passive=True)
        while True:
            incoming: AbstractIncomingMessage | None = await queue.get(fail=False)
            if incoming is None:
                break
            found.append(PeekedMessage(incoming.message_id, incoming.body, dict(incoming.headers)))
    return found
