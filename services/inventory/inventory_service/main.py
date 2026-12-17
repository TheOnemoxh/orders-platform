from functools import partial
from pathlib import Path

from fastapi import FastAPI

from inventory_service import handlers
from inventory_service.api import router
from inventory_service.settings import Settings
from opkit.service import ServiceRuntime, Subscription, create_app


def build_runtime(settings: Settings | None = None) -> ServiceRuntime:
    settings = settings or Settings()
    return ServiceRuntime(
        settings=settings,
        migrations=Path(__file__).parent / "migrations",
        subscription=Subscription(
            bindings=["cmd.inventory.*", "evt.order.confirmed"],
            handlers={
                "inventory.reserve": partial(
                    handlers.reserve, max_retries=settings.occ_max_retries
                ),
                "inventory.release": handlers.release,
                "order.confirmed": handlers.commit,
            },
        ),
    )


def build_app(settings: Settings | None = None, *, start_runtime: bool = True) -> FastAPI:
    return create_app(
        build_runtime(settings),
        title="Inventory Service",
        routers=[router],
        start_runtime=start_runtime,
    )


app = build_app()
