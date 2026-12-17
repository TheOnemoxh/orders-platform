"""Shared test fixtures: real Postgres and RabbitMQ via Testcontainers.

Set ``TEST_DATABASE_URL`` / ``TEST_RABBITMQ_URL`` to reuse servers you already run
(e.g. ``docker compose up postgres rabbitmq``) instead of starting containers.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from pathlib import Path

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from opkit.db import create_engine, create_sessionmaker
from opkit.migrate import OPKIT_MIGRATIONS, apply_migrations, to_asyncpg_dsn

MakeDb = Callable[[Path | None], Awaitable[str]]


@pytest.fixture(scope="session")
def postgres_url() -> Iterator[str]:
    if url := os.environ.get("TEST_DATABASE_URL"):
        yield url
        return
    from testcontainers.postgres import PostgresContainer

    with PostgresContainer("postgres:16-alpine", driver="asyncpg") as pg:
        yield pg.get_connection_url()


@pytest.fixture(scope="session")
def rabbitmq_url() -> Iterator[str]:
    if url := os.environ.get("TEST_RABBITMQ_URL"):
        yield url
        return
    from testcontainers.rabbitmq import RabbitMqContainer

    with RabbitMqContainer("rabbitmq:3.13-management-alpine") as rabbit:
        host = rabbit.get_container_host_ip()
        port = rabbit.get_exposed_port(rabbit.port)
        yield f"amqp://guest:guest@{host}:{port}/"


@pytest.fixture
def make_db(postgres_url: str) -> MakeDb:
    """Create an empty database with opkit's (and optionally a service's) migrations."""

    async def make(migrations: Path | None = None) -> str:
        name = f"test_{uuid.uuid4().hex[:12]}"
        admin = await asyncpg.connect(to_asyncpg_dsn(postgres_url))
        try:
            await admin.execute(f'CREATE DATABASE "{name}"')
        finally:
            await admin.close()
        url = f"{postgres_url.rsplit('/', 1)[0]}/{name}"
        sources = [("opkit", OPKIT_MIGRATIONS)]
        if migrations is not None:
            sources.append(("service", migrations))
        await apply_migrations(url, sources)
        return url

    return make


@pytest.fixture
async def sessions_for() -> AsyncIterator[Callable[[str], async_sessionmaker[AsyncSession]]]:
    engines = []

    def factory(url: str) -> async_sessionmaker[AsyncSession]:
        engine = create_engine(url, pool_size=5)
        engines.append(engine)
        return create_sessionmaker(engine)

    yield factory
    for engine in engines:
        await engine.dispose()
