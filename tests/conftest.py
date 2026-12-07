"""Tests run against real PostgreSQL and RabbitMQ: `docker compose up -d postgres rabbitmq`.

A dedicated database (`payments_test`) is recreated from migrations for every test session,
so the tests never touch the data of a locally running service.
"""

import asyncio
import os
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.api.main import create_app
from app.config import Settings
from app.db import create_engine, create_session_factory

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TEST_DB_NAME = "payments_test"
API_KEY = "test-api-key"


@pytest.fixture(scope="session")
def settings() -> Settings:
    base = Settings(api_key=API_KEY)  # connection URLs come from the environment / .env
    database_url = make_url(base.database_url).set(database=TEST_DB_NAME)
    return base.model_copy(
        update={
            "database_url": database_url.render_as_string(hide_password=False),
            "gateway_min_delay": 0,
            "gateway_max_delay": 0,
            "retry_base_delay": 0.05,
        }
    )


async def _recreate_database(database_url: str) -> None:
    url = make_url(database_url)
    admin = create_async_engine(url.set(database="postgres"), isolation_level="AUTOCOMMIT")
    async with admin.connect() as conn:
        await conn.execute(text(f'DROP DATABASE IF EXISTS "{url.database}" WITH (FORCE)'))
        await conn.execute(text(f'CREATE DATABASE "{url.database}"'))
    await admin.dispose()

    migrate = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "alembic",
        "upgrade",
        "head",
        cwd=PROJECT_ROOT,
        env={**os.environ, "DATABASE_URL": database_url, "API_KEY": API_KEY},
    )
    assert await migrate.wait() == 0, "alembic upgrade head failed"


@pytest.fixture(scope="session")
async def session_factory(settings: Settings) -> AsyncIterator[async_sessionmaker]:
    await _recreate_database(settings.database_url)
    engine = create_engine(settings.database_url)
    yield create_session_factory(engine)
    await engine.dispose()


@pytest.fixture(autouse=True)
async def clean_tables(session_factory: async_sessionmaker) -> None:
    async with session_factory() as session:
        await session.execute(text("TRUNCATE payments, outbox"))
        await session.commit()


@pytest.fixture
async def client(
    settings: Settings, session_factory: async_sessionmaker
) -> AsyncIterator[AsyncClient]:
    app = create_app(settings)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            headers={"X-API-Key": API_KEY},
        ) as client,
    ):
        yield client
