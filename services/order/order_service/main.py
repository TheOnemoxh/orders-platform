from datetime import timedelta
from pathlib import Path

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncSession

from opkit.envelope import Envelope
from opkit.service import ServiceRuntime, Subscription, create_app
from order_service.api import admin, router
from order_service.events import SagaEventHub
from order_service.orchestrator import handle_reply, run_retention, run_sweeper
from order_service.settings import Settings

REPLIES = (
    "inventory.reserved",
    "inventory.rejected",
    "inventory.released",
    "payment.charged",
    "payment.declined",
    "payment.refunded",
    "shipping.scheduled",
    "shipping.failed",
    "shipping.cancelled",
)


def build_runtime(settings: Settings | None = None) -> ServiceRuntime:
    settings = settings or Settings()
    step_timeout = timedelta(seconds=settings.step_timeout_seconds)

    async def on_reply(session: AsyncSession, envelope: Envelope) -> None:
        await handle_reply(session, envelope, step_timeout=step_timeout)

    async def timeout_sweeper(runtime: ServiceRuntime) -> None:
        await run_sweeper(
            runtime.sessionmaker,
            step_timeout=step_timeout,
            max_compensation_attempts=settings.max_compensation_attempts,
            retry_backoff=settings.compensation_retry_seconds,
            interval=settings.sweeper_interval_seconds,
        )

    async def live_events(runtime: ServiceRuntime) -> None:
        await runtime.extensions["events"].run()

    async def retention(runtime: ServiceRuntime) -> None:
        if settings.order_retention_days is not None:
            await run_retention(runtime.sessionmaker, timedelta(days=settings.order_retention_days))

    runtime = ServiceRuntime(
        settings=settings,
        migrations=Path(__file__).parent / "migrations",
        subscription=Subscription(
            bindings=["evt.inventory.*", "evt.payment.*", "evt.shipping.*"],
            handlers=dict.fromkeys(REPLIES, on_reply),
        ),
        background=[timeout_sweeper, live_events, retention],
    )
    runtime.extensions["events"] = SagaEventHub(
        runtime.sessionmaker, max_subscribers=settings.max_sse_clients
    )
    return runtime


def build_app(settings: Settings | None = None, *, start_runtime: bool = True) -> FastAPI:
    return create_app(
        build_runtime(settings),
        title="Order Service",
        routers=[router, admin],
        start_runtime=start_runtime,
    )


app = build_app()
