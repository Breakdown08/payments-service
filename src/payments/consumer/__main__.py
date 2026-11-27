import asyncio
import random
import signal

import httpx
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from payments.config import Settings
from payments.consumer.app import running_consumer
from payments.consumer.gateway import EmulatedGateway
from payments.consumer.processor import PaymentProcessor
from payments.consumer.webhook import HttpWebhookSender
from payments.db import create_engine_and_sessionmaker
from payments.domain import utc_now
from payments.logging import configure_logging


async def main() -> None:
    settings: Settings = Settings()
    engine: AsyncEngine
    session_factory: async_sessionmaker[AsyncSession]
    engine, session_factory = create_engine_and_sessionmaker(settings)
    stop: asyncio.Event = asyncio.Event()
    loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
    sig: signal.Signals
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    client: httpx.AsyncClient
    async with httpx.AsyncClient() as client:
        processor: PaymentProcessor = PaymentProcessor(
            session_factory=session_factory,
            gateway=EmulatedGateway(
                rng=random.Random(settings.gateway_seed),
                min_delay_s=settings.gateway_min_delay_s,
                max_delay_s=settings.gateway_max_delay_s,
                success_rate=settings.gateway_success_rate,
            ),
            webhook=HttpWebhookSender(client, settings.webhook_timeout_s),
            clock=utc_now,
        )
        async with running_consumer(settings, processor):
            await stop.wait()
    await engine.dispose()


if __name__ == "__main__":
    configure_logging()
    asyncio.run(main())
