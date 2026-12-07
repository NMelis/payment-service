"""Tests run against real PostgreSQL and RabbitMQ: `docker compose up -d postgres rabbitmq`.

A dedicated database and RabbitMQ virtual host (both `payments_test`) are recreated for every
test session, so the tests never touch the data or queues of a locally running service.
"""

import asyncio
import os
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
from faststream.rabbit import RabbitBroker
from httpx import ASGITransport, AsyncClient
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.api.main import create_app
from app.config import Settings
from app.db import create_engine, create_session_factory
from app.messaging import (
    PAYMENTS_DLQ,
    PAYMENTS_QUEUE,
    create_broker,
    declare_topology,
    retry_queue,
)
from app.uow import UnitOfWorkFactory, unit_of_work_factory
from app.workers.consumer import build_consumer
from tests.fakes import FakeGateway, StartConsumer, WebhookReceiver

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TEST_NAME = "payments_test"  # test database and RabbitMQ virtual host
API_KEY = "test-api-key"


class TestEnvironment(BaseSettings):
    """Test-only settings, read like the app's own: environment first, then .env."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    rabbitmq_management_port: int = 15672


@pytest.fixture(scope="session")
def settings() -> Settings:
    base = Settings(api_key=API_KEY)  # connection URLs come from the environment / .env
    database_url = make_url(base.database_url).set(database=TEST_NAME)
    rabbitmq_url = httpx.URL(base.rabbitmq_url).copy_with(path=f"/{TEST_NAME}")
    return base.model_copy(
        update={
            "database_url": database_url.render_as_string(hide_password=False),
            "rabbitmq_url": str(rabbitmq_url),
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
        env={**os.environ, "DATABASE_URL": database_url},
    )
    assert await migrate.wait() == 0, "alembic upgrade head failed"


@pytest.fixture(scope="session")
async def session_factory(settings: Settings) -> AsyncIterator[async_sessionmaker]:
    await _recreate_database(settings.database_url)
    engine = create_engine(settings.database_url)
    yield create_session_factory(engine)
    await engine.dispose()


@pytest.fixture(scope="session")
def uow_factory(session_factory: async_sessionmaker) -> UnitOfWorkFactory:
    return unit_of_work_factory(session_factory)


@pytest.fixture(autouse=True)
async def clean_tables(session_factory: async_sessionmaker) -> None:
    async with session_factory() as session:
        await session.execute(text("TRUNCATE payments, outbox"))
        await session.commit()


@pytest.fixture
async def client(
    settings: Settings,
    session_factory: async_sessionmaker,  # creates the test database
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


async def _recreate_vhost(rabbitmq_url: str) -> None:
    url = httpx.URL(rabbitmq_url)
    vhost = url.path.lstrip("/")
    management_port = TestEnvironment().rabbitmq_management_port
    async with httpx.AsyncClient(
        base_url=f"http://{url.host}:{management_port}/api",
        auth=(url.username, url.password),
    ) as api:
        await api.delete(f"/vhosts/{vhost}")
        (await api.put(f"/vhosts/{vhost}")).raise_for_status()
        permissions = {"configure": ".*", "write": ".*", "read": ".*"}
        (await api.put(f"/permissions/{vhost}/{url.username}", json=permissions)).raise_for_status()


@pytest.fixture(scope="session")
async def rabbitmq_vhost(settings: Settings) -> None:
    await _recreate_vhost(settings.rabbitmq_url)


@pytest.fixture
async def broker(settings: Settings, rabbitmq_vhost: None) -> AsyncIterator[RabbitBroker]:
    async with create_broker(settings) as broker:
        await declare_topology(broker, settings)
        retry_queues = [
            retry_queue(attempt, settings.retry_base_delay)
            for attempt in range(1, settings.max_attempts)
        ]
        for queue in (PAYMENTS_QUEUE, PAYMENTS_DLQ, *retry_queues):
            await (await broker.declare_queue(queue)).purge()
        yield broker


@pytest.fixture
def receiver() -> WebhookReceiver:
    return WebhookReceiver()


@pytest.fixture
async def start_consumer(
    settings: Settings,
    uow_factory: UnitOfWorkFactory,
    broker: RabbitBroker,  # declares the topology and purges the queues
    receiver: WebhookReceiver,
) -> AsyncIterator[StartConsumer]:
    """Starts consumers wired to the test database, broker and webhook receiver."""
    async with receiver.client() as http_client:
        consumers: list[RabbitBroker] = []

        async def start(gateway: FakeGateway, **settings_overrides) -> None:
            consumer_settings = settings.model_copy(update=settings_overrides)
            consumer = build_consumer(consumer_settings, uow_factory, gateway, http_client)
            await consumer.start()
            consumers.append(consumer)

        yield start
        for consumer in consumers:
            await consumer.stop()
