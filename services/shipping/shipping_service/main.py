from functools import partial
from pathlib import Path

from fastapi import FastAPI

from opkit.service import ServiceRuntime, Subscription, create_app
from shipping_service import handlers
from shipping_service.api import router
from shipping_service.settings import Settings


def build_runtime(settings: Settings | None = None) -> ServiceRuntime:
    settings = settings or Settings()
    return ServiceRuntime(
        settings=settings,
        migrations=Path(__file__).parent / "migrations",
        subscription=Subscription(
            bindings=["cmd.shipping.*"],
            handlers={
                "shipping.schedule": partial(handlers.schedule, unsupported=settings.unsupported),
                "shipping.cancel": handlers.cancel,
            },
            prelude=handlers.simulate_latency,
        ),
    )


def build_app(settings: Settings | None = None, *, start_runtime: bool = True) -> FastAPI:
    return create_app(
        build_runtime(settings),
        title="Shipping Service",
        routers=[router],
        start_runtime=start_runtime,
    )


app = build_app()
