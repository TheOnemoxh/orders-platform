from pathlib import Path

from fastapi import FastAPI

from notification_service.api import router
from notification_service.handlers import notify
from notification_service.settings import Settings
from opkit.service import ServiceRuntime, Subscription, create_app


def build_runtime(settings: Settings | None = None) -> ServiceRuntime:
    return ServiceRuntime(
        settings=settings or Settings(),
        migrations=Path(__file__).parent / "migrations",
        subscription=Subscription(
            bindings=["evt.order.*"],
            handlers={
                "order.confirmed": notify,
                "order.cancelled": notify,
                "order.requires_attention": notify,
            },
        ),
    )


def build_app(settings: Settings | None = None, *, start_runtime: bool = True) -> FastAPI:
    return create_app(
        build_runtime(settings),
        title="Notification Service",
        routers=[router],
        start_runtime=start_runtime,
    )


app = build_app()
