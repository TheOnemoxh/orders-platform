"""Service runtime: one place that wires DB, migrations, broker, outbox relay and HTTP.

A service declares *what* it does (its migrations, subscriptions, background loops and
routers); :class:`ServiceRuntime` takes care of *how* it starts and stops.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import secrets
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Any

import structlog
from fastapi import APIRouter, FastAPI, Header, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from opentelemetry.trace import SpanKind
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from opkit import contracts
from opkit.db import create_engine, create_sessionmaker
from opkit.envelope import Envelope
from opkit.inbox import claim
from opkit.logging import configure_logging, get_logger
from opkit.messaging import Broker
from opkit.metrics import HTTP_LATENCY, HTTP_REQUESTS, MESSAGES_CONSUMED
from opkit.migrate import OPKIT_MIGRATIONS, apply_migrations
from opkit.outbox import OutboxRelay
from opkit.settings import ServiceSettings
from opkit.telemetry import extract_context, setup_tracing, tracer

MessageHandler = Callable[[AsyncSession, Envelope], Awaitable[None]]
BackgroundTask = Callable[["ServiceRuntime"], Awaitable[None]]
Prelude = Callable[["ServiceRuntime", Envelope], Awaitable[None]]

log = get_logger(__name__)


@dataclass(frozen=True)
class Subscription:
    """Route messages matching ``bindings`` to ``handler`` (dispatched on ``Envelope.type``)."""

    bindings: Sequence[str]
    handlers: dict[str, MessageHandler]
    prelude: Prelude | None = None
    """Runs before the handler's transaction opens (e.g. simulated latency), so slow
    work there never holds a database connection or row locks."""


@dataclass
class ServiceRuntime:
    settings: ServiceSettings
    migrations: Path
    subscription: Subscription | None = None
    background: Sequence[BackgroundTask] = ()
    extensions: dict[str, Any] = field(default_factory=dict)
    """Service-specific objects that routes reach through the runtime (e.g. an event hub)."""
    _tasks: list[asyncio.Task[None]] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.engine = create_engine(self.settings.database_url, self.settings.db_pool_size)
        self.sessionmaker = create_sessionmaker(self.engine)
        self.broker = Broker(
            self.settings.rabbitmq_url, self.settings.service_name, self.settings.retry_delays
        )
        self.relay = OutboxRelay(
            self.sessionmaker,
            self.broker,
            self.settings.service_name,
            batch_size=self.settings.outbox_batch_size,
            poll_interval=self.settings.outbox_poll_interval,
            retention=timedelta(hours=self.settings.outbox_retention_hours),
            inbox_retention=timedelta(days=self.settings.inbox_retention_days),
        )

    @property
    def queue(self) -> str:
        return str(self.settings.service_name)

    async def handle(self, envelope: Envelope) -> None:
        """Run the handler for one message inside a transaction guarded by the inbox.

        The payload is checked against its contract first: a message that breaks it raises
        :class:`~opkit.contracts.NonRetryableError` and goes straight to the DLQ.
        """
        if self.subscription is None:
            return
        handler = self.subscription.handlers.get(envelope.type)
        structlog.contextvars.bind_contextvars(
            correlation_id=str(envelope.correlation_id),
            message_id=str(envelope.message_id),
            message_type=envelope.type,
        )
        try:
            with tracer().start_as_current_span(
                f"consume {envelope.type}",
                context=extract_context(envelope.trace),
                kind=SpanKind.CONSUMER,
                attributes={
                    "messaging.system": "rabbitmq",
                    "messaging.message.id": str(envelope.message_id),
                    "saga.correlation_id": str(envelope.correlation_id),
                },
            ):
                if handler is not None:
                    contracts.validate(envelope)
                    if self.subscription.prelude is not None:
                        await self.subscription.prelude(self, envelope)
                async with self.sessionmaker() as session, session.begin():
                    if not await claim(session, envelope.message_id, self.queue, envelope.type):
                        MESSAGES_CONSUMED.labels(self.queue, envelope.type, "duplicate").inc()
                        log.info("duplicate_message_skipped")
                        return
                    if handler is None:
                        log.warning("no_handler_for_message")
                        return
                    await handler(session, envelope)
        finally:
            structlog.contextvars.unbind_contextvars("correlation_id", "message_id", "message_type")

    async def start(self) -> None:
        configure_logging(self.settings.log_level, self.settings.log_json)
        setup_tracing(self.settings.service_name, self.settings.otlp_endpoint)
        await apply_migrations(
            self.settings.database_url,
            [("opkit", OPKIT_MIGRATIONS), (self.settings.service_name, self.migrations)],
        )
        await self.broker.connect()
        if self.subscription is not None:
            await self.broker.subscribe(
                self.queue, self.subscription.bindings, self.handle, self.settings.prefetch
            )
        self._spawn("outbox-relay", self.relay.run)
        for task in self.background:
            self._spawn(getattr(task, "__name__", "background"), functools.partial(task, self))
        log.info("service_started", service=self.settings.service_name)

    def _spawn(self, name: str, factory: Callable[[], Awaitable[None]]) -> None:
        """Run a long-lived loop, restarting it if it ever crashes."""

        async def supervised() -> None:
            while True:
                try:
                    await factory()
                    return
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("background_task_crashed", task=name)
                    await asyncio.sleep(1)

        self._tasks.append(asyncio.create_task(supervised(), name=name))

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._tasks.clear()
        await self.broker.close()
        await self.engine.dispose()

    async def ready(self) -> tuple[bool, dict[str, str]]:
        checks: dict[str, str] = {}
        try:
            async with self.engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            checks["database"] = "ok"
        except Exception as exc:
            checks["database"] = f"error: {exc.__class__.__name__}"
        checks["broker"] = "ok" if self.broker.is_connected else "disconnected"
        if self.subscription is not None:
            checks["consumer"] = "ok" if self.broker.is_consuming else "stopped"
        return all(v == "ok" for v in checks.values()), checks


def create_app(
    runtime: ServiceRuntime,
    *,
    title: str,
    routers: Sequence[APIRouter] = (),
    start_runtime: bool = True,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if start_runtime:
            await runtime.start()
        yield
        if start_runtime:
            await runtime.stop()

    app = FastAPI(title=title, version="0.1.0", lifespan=lifespan)
    app.state.runtime = runtime
    service = runtime.settings.service_name

    @app.middleware("http")
    async def http_metrics(request: Request, call_next):  # type: ignore[no-untyped-def]
        started = time.perf_counter()
        status = 500
        try:
            response: Response = await call_next(request)
            status = response.status_code
        finally:  # an unhandled exception still counts, as the 500 it becomes
            route = request.scope.get("route")
            path = getattr(route, "path", "unmatched")
            if path not in ("/metrics", "/healthz", "/readyz"):
                elapsed = time.perf_counter() - started
                HTTP_REQUESTS.labels(service, request.method, path, str(status)).inc()
                HTTP_LATENCY.labels(service, request.method, path).observe(elapsed)
                if runtime.settings.access_log:
                    log.info(
                        "http_request",
                        method=request.method,
                        route=path,
                        status=status,
                        duration_ms=round(elapsed * 1000, 1),
                    )
        return response

    @app.get("/healthz", include_in_schema=False)
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz", include_in_schema=False)
    async def readyz() -> JSONResponse:
        ok, checks = await runtime.ready()
        return JSONResponse({"status": "ok" if ok else "degraded", **checks}, 200 if ok else 503)

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    for router in routers:
        app.include_router(router)

    if runtime.settings.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=runtime.settings.cors_origins,
            allow_methods=["GET", "POST", "PUT"],
            allow_headers=["Content-Type", "Idempotency-Key", "X-Admin-Key"],
            expose_headers=["Location", "Idempotent-Replayed"],
        )

    if runtime.settings.otlp_endpoint:
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
        from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor

        FastAPIInstrumentor.instrument_app(app, excluded_urls="healthz,readyz,metrics")
        SQLAlchemyInstrumentor().instrument(  # type: ignore[no-untyped-call]
            engine=runtime.engine.sync_engine
        )
    return app


async def require_admin(
    request: Request, x_admin_key: Annotated[str | None, Header()] = None
) -> None:
    """FastAPI dependency for operator routes: checks ``X-Admin-Key`` when a key is set.

    Without ``ADMIN_API_KEY`` (local development) admin routes stay open.
    """
    expected = request.app.state.runtime.settings.admin_api_key
    if expected and not (x_admin_key and secrets.compare_digest(x_admin_key, expected)):
        raise HTTPException(401, "this route needs a valid X-Admin-Key header")


async def get_session(request: Request) -> AsyncIterator[AsyncSession]:
    """FastAPI dependency: a session bound to the service's database."""
    runtime: ServiceRuntime = request.app.state.runtime
    async with runtime.sessionmaker() as session:
        yield session
