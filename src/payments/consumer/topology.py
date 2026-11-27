from typing import Any

from aio_pika.abc import AbstractExchange, AbstractQueue
from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from payments.config import Settings
from payments.consumer.retry import retry_delay_ms, retry_queue_name

MAIN_EXCHANGE: str = "payments"
RETRY_EXCHANGE: str = "payments.retry"
DLX_EXCHANGE: str = "payments.dlx"
MAIN_QUEUE: str = "payments.new"
MAIN_ROUTING_KEY: str = "payments.new"
DLQ: str = "payments.new.dlq"
DLQ_ROUTING_KEY: str = "payments.new.dlq"


def exchange(name: str) -> RabbitExchange:
    return RabbitExchange(name, type=ExchangeType.DIRECT, durable=True)


def main_queue() -> RabbitQueue:
    arguments: Any = {"x-dead-letter-exchange": DLX_EXCHANGE, "x-dead-letter-routing-key": DLQ_ROUTING_KEY}
    return RabbitQueue(MAIN_QUEUE, durable=True, routing_key=MAIN_ROUTING_KEY, arguments=arguments)


def retry_queue(attempt: int, base_ms: int) -> RabbitQueue:
    name: str = retry_queue_name(attempt)
    arguments: Any = {
        "x-message-ttl": retry_delay_ms(attempt, base_ms),
        "x-dead-letter-exchange": MAIN_EXCHANGE,
        "x-dead-letter-routing-key": MAIN_ROUTING_KEY,
    }
    return RabbitQueue(name, durable=True, routing_key=name, arguments=arguments)


def dead_letter_queue() -> RabbitQueue:
    return RabbitQueue(DLQ, durable=True, routing_key=DLQ_ROUTING_KEY)


async def bind(broker: RabbitBroker, queue: RabbitQueue, to: RabbitExchange) -> None:
    declared_exchange: AbstractExchange = await broker.declare_exchange(to)
    declared_queue: AbstractQueue = await broker.declare_queue(queue)
    await declared_queue.bind(declared_exchange, routing_key=queue.routing_key)


async def declare_topology(broker: RabbitBroker, settings: Settings) -> None:
    """Idempotent: consumer and relay both call it at start, in any order."""
    await bind(broker, main_queue(), exchange(MAIN_EXCHANGE))
    attempt: int
    for attempt in range(1, settings.max_attempts):
        await bind(broker, retry_queue(attempt, settings.retry_base_delay_ms), exchange(RETRY_EXCHANGE))
    await bind(broker, dead_letter_queue(), exchange(DLX_EXCHANGE))
