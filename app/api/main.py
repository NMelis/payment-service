from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.payments import router as payments_router
from app.config import Settings, get_settings
from app.db import create_engine, create_session_factory
from app.uow import unit_of_work_factory


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    engine = create_engine(app.state.settings.database_url)
    app.state.uow_factory = unit_of_work_factory(create_session_factory(engine))
    yield
    await engine.dispose()


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    if settings.api_key is None:
        raise RuntimeError("API_KEY must be set")

    app = FastAPI(title="Payment service", version="0.1.0", lifespan=lifespan)
    app.state.settings = settings
    app.include_router(payments_router)

    @app.get("/health", include_in_schema=False)
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    return app
