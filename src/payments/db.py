from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from payments.config import Settings


def create_engine_and_sessionmaker(
    settings: Settings,
) -> tuple[AsyncEngine, async_sessionmaker[AsyncSession]]:
    """The engine does not connect until the first query."""
    engine: AsyncEngine = create_async_engine(settings.database_url, pool_size=settings.db_pool_size)
    return engine, async_sessionmaker(engine, expire_on_commit=False)
