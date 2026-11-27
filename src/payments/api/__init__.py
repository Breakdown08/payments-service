from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from payments.api.routes import router
from payments.config import Settings
from payments.db import create_engine_and_sessionmaker


def create_app(settings: Settings | None = None) -> FastAPI:
    """Builds the engine, does not connect: requests that never reach the database work without one."""
    resolved: Settings = settings if settings is not None else Settings()
    engine: AsyncEngine
    session_factory: async_sessionmaker[AsyncSession]
    engine, session_factory = create_engine_and_sessionmaker(resolved)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        yield
        await engine.dispose()

    app: FastAPI = FastAPI(title="payments-service", lifespan=lifespan)
    app.state.settings = resolved
    app.state.engine = engine
    app.state.session_factory = session_factory
    app.include_router(router)
    return app
