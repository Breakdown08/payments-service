import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from faststream import AckPolicy
from faststream.rabbit import Channel, RabbitBroker, RabbitMessage

from payments.config import Settings
from payments.consumer.processor import PaymentProcessor
from payments.consumer.retry import is_retryable, retry_queue_name
from payments.consumer.topology import (
    DLQ_ROUTING_KEY,
    DLX_EXCHANGE,
    MAIN_EXCHANGE,
    RETRY_EXCHANGE,
    declare_topology,
    exchange,
    main_queue,
)
from payments.logging import log_event
from payments.schemas import PaymentCreatedEvent

logger: logging.Logger = logging.getLogger(__name__)

ATTEMPT_HEADER: str = "x-attempt"
ERROR_HEADER: str = "x-last-error"
PUBLISH_TIMEOUT_S: float = 10.0


def attempt_of(message: RabbitMessage) -> int:
    """The attempt number of a delivery; messages from the relay carry no header: attempt 1."""
    value: object = message.headers.get(ATTEMPT_HEADER)
    if isinstance(value, int) and not isinstance(value, bool) and value >= 1:
        return value
    return 1


def create_consumer_broker(settings: Settings, processor: PaymentProcessor) -> RabbitBroker:
    if settings.db_pool_size < settings.consumer_prefetch:
        raise ValueError(
            f"db_pool_size ({settings.db_pool_size}) must be >= consumer_prefetch "
            f"({settings.consumer_prefetch}): every message in flight holds a connection"
        )
    broker: RabbitBroker = RabbitBroker(
        settings.rabbitmq_url, default_channel=Channel(publisher_confirms=True, on_return_raises=True)
    )

    async def republish(
        message: RabbitMessage, exchange_name: str, routing_key: str, attempt: int, error: str
    ) -> None:
        await broker.publish(
            message.body,
            exchange=exchange_name,
            routing_key=routing_key,
            mandatory=True,
            persist=True,
            message_id=message.message_id,
            content_type="application/json",
            headers={ATTEMPT_HEADER: attempt, ERROR_HEADER: error},
            timeout=PUBLISH_TIMEOUT_S,
        )

    @broker.subscriber(
        main_queue(),
        exchange(MAIN_EXCHANGE),
        channel=Channel(prefetch_count=settings.consumer_prefetch),
        ack_policy=AckPolicy.REJECT_ON_ERROR,
    )
    async def on_payment_created(event: PaymentCreatedEvent, message: RabbitMessage) -> None:
        try:
            await processor.handle(event)
        except Exception as exc:
            if not is_retryable(exc):
                raise  # rejected without requeue: RabbitMQ dead-letters it to the DLQ
            attempt: int = attempt_of(message)
            error: str = f"{type(exc).__name__}: {exc}"[:500]
            if attempt < settings.max_attempts:
                log_event(
                    logger, "message_retry", payment_id=str(event.payment_id), attempt=attempt, error=error
                )
                await republish(message, RETRY_EXCHANGE, retry_queue_name(attempt), attempt + 1, error)
            else:
                log_event(
                    logger,
                    "message_dead_lettered",
                    level=logging.WARNING,
                    payment_id=str(event.payment_id),
                    attempt=attempt,
                    error=error,
                )
                await republish(message, DLX_EXCHANGE, DLQ_ROUTING_KEY, attempt, error)

    return broker


@asynccontextmanager
async def running_consumer(settings: Settings, processor: PaymentProcessor) -> AsyncGenerator[RabbitBroker]:
    broker: RabbitBroker = create_consumer_broker(settings, processor)
    await broker.start()
    try:
        await declare_topology(broker, settings)
        yield broker
    finally:
        await broker.stop()
