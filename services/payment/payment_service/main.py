from functools import partial
from pathlib import Path

from fastapi import FastAPI

from opkit.service import ServiceRuntime, Subscription, create_app
from payment_service import handlers
from payment_service.api import router
from payment_service.settings import Settings


def build_runtime(settings: Settings | None = None) -> ServiceRuntime:
    settings = settings or Settings()
    return ServiceRuntime(
        settings=settings,
        migrations=Path(__file__).parent / "migrations",
        subscription=Subscription(
            bindings=["cmd.payment.*"],
            handlers={
                "payment.charge": partial(
                    handlers.charge, max_charge_cents=settings.max_charge_cents
                ),
                "payment.refund": handlers.refund,
            },
            prelude=handlers.simulate_latency,
        ),
    )


def build_app(settings: Settings | None = None, *, start_runtime: bool = True) -> FastAPI:
    return create_app(
        build_runtime(settings),
        title="Payment Service",
        routers=[router],
        start_runtime=start_runtime,
    )


app = build_app()
