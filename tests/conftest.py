import os
import subprocess
import sys
import warnings
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import httpx
import pytest
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from payments.config import Settings
from tests.support import api_client, reset_topology

ROOT: Path = Path(__file__).resolve().parents[1]
API_KEY: str = "test-key"


@pytest.fixture(scope="session")
def postgres_url() -> Iterator[str]:
    """PostgreSQL 17 for the whole session; the schema comes from `alembic upgrade head`."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        from testcontainers.community.postgres import PostgresContainer

    container: PostgresContainer
    with PostgresContainer("postgres:17-alpine", driver="asyncpg") as container:
        url: str = container.get_connection_url()
        done: subprocess.CompletedProcess[str] = subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            cwd=ROOT,
            env={**os.environ, "DATABASE_URL": url, "API_KEY": API_KEY},
            capture_output=True,
            text=True,
        )
        if done.returncode != 0:
            pytest.fail(f"alembic upgrade head failed:\n{done.stdout}\n{done.stderr}", pytrace=False)
        yield url


@pytest.fixture(scope="session")
def rabbit_url() -> Iterator[str]:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        from testcontainers.community.rabbitmq import RabbitMqContainer

    container: RabbitMqContainer
    with RabbitMqContainer("rabbitmq:4-alpine") as container:
        host: str = container.get_container_host_ip()
        port: str | int = container.get_exposed_port(5672)
        yield f"amqp://guest:guest@{host}:{port}/"


@pytest.fixture
def plain_settings() -> Settings:
    """Settings for tests that never reach a database."""
    return Settings(api_key=SecretStr(API_KEY))


@pytest.fixture
def settings(postgres_url: str) -> Settings:
    return Settings(
        api_key=SecretStr(API_KEY),
        database_url=postgres_url,
        db_pool_size=60,
        retry_base_delay_ms=300,
        max_attempts=3,
        consumer_prefetch=4,
    )


@pytest.fixture
async def mq_settings(settings: Settings, rabbit_url: str) -> Settings:
    """Settings with a clean RabbitMQ: topology deleted and declared again."""
    result: Settings = settings.model_copy(update={"rabbitmq_url": rabbit_url})
    await reset_topology(result)
    return result


@pytest.fixture
async def session_factory(settings: Settings) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine: AsyncEngine = create_async_engine(settings.database_url, pool_size=60)
    conn: AsyncConnection
    async with engine.begin() as conn:
        await conn.execute(text("TRUNCATE outbox, payments RESTART IDENTITY CASCADE"))
    yield async_sessionmaker(engine, expire_on_commit=False)
    await engine.dispose()


@pytest.fixture
async def client(
    settings: Settings, session_factory: async_sessionmaker[AsyncSession]
) -> AsyncIterator[httpx.AsyncClient]:
    c: httpx.AsyncClient
    async with api_client(settings) as c:
        yield c


@pytest.fixture
async def plain_client(plain_settings: Settings) -> AsyncIterator[httpx.AsyncClient]:
    c: httpx.AsyncClient
    async with api_client(plain_settings) as c:
        yield c
