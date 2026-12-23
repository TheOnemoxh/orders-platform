"""All five services started in-process against real Postgres and RabbitMQ.

This exercises the real runtime (migrations, broker topology, outbox relay, consumers,
timeout sweeper) without building any image. The docker-compose e2e suite in
``tests/e2e`` covers the same flows across real containers.
"""

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
from sqlalchemy import select, update

from inventory_service.api import router as inventory_router
from inventory_service.main import build_runtime as inventory_runtime
from inventory_service.settings import Settings as InventorySettings
from notification_service.api import router as notification_router
from notification_service.main import build_runtime as notification_runtime
from notification_service.settings import Settings as NotificationSettings
from opkit.service import ServiceRuntime, create_app
from order_service.api import router as order_router
from order_service.main import build_runtime as order_runtime
from order_service.settings import Settings as OrderSettings
from payment_service.main import build_runtime as payment_runtime
from payment_service.models import chaos, payments
from payment_service.settings import Settings as PaymentSettings
from shipping_service.main import build_runtime as shipping_runtime
from shipping_service.settings import Settings as ShippingSettings

ADDRESS = {"line1": "Cra 7", "city": "Bogota", "country": "CO"}


@pytest.fixture
async def platform(make_db, rabbitmq_url: str) -> AsyncIterator[dict[str, Any]]:
    common = {
        "rabbitmq_url": rabbitmq_url,
        "log_json": False,
        "outbox_poll_interval": 0.1,
        "retry_delays": (0.2, 0.4, 0.8),
    }
    runtimes: dict[str, ServiceRuntime] = {
        "order": order_runtime(
            OrderSettings(
                database_url=await make_db(),
                step_timeout_seconds=3,
                max_compensation_attempts=2,
                compensation_retry_seconds=(1.0,),
                sweeper_interval_seconds=0.2,
                **common,
            )
        ),
        "inventory": inventory_runtime(InventorySettings(database_url=await make_db(), **common)),
        "payment": payment_runtime(PaymentSettings(database_url=await make_db(), **common)),
        "shipping": shipping_runtime(ShippingSettings(database_url=await make_db(), **common)),
        "notification": notification_runtime(
            NotificationSettings(database_url=await make_db(), **common)
        ),
    }
    for runtime in runtimes.values():
        await runtime.start()
    routers = {
        "order": order_router,
        "inventory": inventory_router,
        "notification": notification_router,
    }
    apps = {
        name: create_app(runtimes[name], title=name, routers=[router], start_runtime=False)
        for name, router in routers.items()
    }
    clients = {
        name: httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t")
        for name, app in apps.items()
    }
    yield {"runtimes": runtimes, **clients}
    for client in clients.values():
        await client.aclose()
    for runtime in runtimes.values():
        await runtime.stop()


async def place(client: httpx.AsyncClient, key: str, **overrides: Any) -> str:
    body = {
        "customer_id": "samuel",
        "items": [{"sku": "KB-MECH-01", "quantity": 1}],
        "shipping_address": ADDRESS,
    } | overrides
    response = await client.post("/orders", json=body, headers={"Idempotency-Key": key})
    assert response.status_code == 202, response.text
    return str(response.json()["id"])


async def settle(
    client: httpx.AsyncClient, order_id: str, timeout: float = 20, until: str | None = None
) -> dict[str, Any]:
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        order = (await client.get(f"/orders/{order_id}")).json()
        if (until is None and order["status"] != "PENDING") or order["status"] == until:
            return order  # type: ignore[no-any-return]
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(f"order stuck in {order['saga_state']}")
        await asyncio.sleep(0.1)


async def test_every_saga_path_over_the_real_broker(platform) -> None:  # type: ignore[no-untyped-def]
    orders = platform["order"]
    ids = {
        "happy": await place(orders, "inproc-happy"),
        "declined": await place(orders, "inproc-declined", customer_id="ana+decline"),
        "no_carrier": await place(
            orders, "inproc-no-carrier", shipping_address={**ADDRESS, "country": "AQ"}
        ),
        "no_stock": await place(
            orders, "inproc-no-stock", items=[{"sku": "GPU-RTX-LTD", "quantity": 9}]
        ),
    }
    results = {name: await settle(orders, order_id) for name, order_id in ids.items()}

    assert results["happy"]["status"] == "CONFIRMED"
    assert results["happy"]["tracking_number"]
    assert results["declined"]["failure_reason"] == "payment declined: card declined by issuer"
    assert results["no_carrier"]["failure_reason"] == "shipping failed: no carrier delivers to AQ"
    assert results["no_stock"]["failure_reason"].startswith("insufficient stock")
    assert all(r["status"] == "CANCELLED" for n, r in results.items() if n != "happy")

    # Only the confirmed order took stock out of the warehouse; nothing stays reserved.
    await asyncio.sleep(0.5)
    product = (await platform["inventory"].get("/products/KB-MECH-01")).json()
    assert (product["stock_on_hand"], product["reserved"]) == (119, 0)

    notes = (await platform["notification"].get("/notifications")).json()
    assert sorted(n["template"] for n in notes) == ["order_cancelled"] * 3 + ["order_confirmed"]


async def test_payment_timeout_compensates_and_blocks_the_late_charge(platform) -> None:  # type: ignore[no-untyped-def]
    payment: ServiceRuntime = platform["runtimes"]["payment"]
    async with payment.sessionmaker() as s, s.begin():
        await s.execute(update(chaos).values(latency_ms=5000))  # > the 3 s step timeout

    order = await settle(platform["order"], await place(platform["order"], "inproc-timeout"))
    assert order["status"] == "CANCELLED"
    assert order["failure_reason"] == "payment did not answer in time"

    await asyncio.sleep(3)  # let the slow charge finally run: it must be declined
    async with payment.sessionmaker() as s:
        status = await s.scalar(select(payments.c.status))
    assert status == "VOIDED"
    timeline = (await platform["order"].get(f"/orders/{order['id']}")).json()["timeline"]
    assert timeline[-1]["kind"] == "ignored" and timeline[-1]["name"] == "payment.declined"


async def test_saga_stuck_on_a_dead_service_recovers_when_it_returns(platform) -> None:  # type: ignore[no-untyped-def]
    """The payment service dies mid-saga and stays down past every compensation retry.

    The saga parks in REQUIRES_ATTENTION; when payment comes back it works through its
    queue (the late charge and the refunds, concurrently) and the late
    ``payment.refunded`` resumes the compensation: no money is kept and the stock is
    released. Nothing is left half-done.
    """
    payment: ServiceRuntime = platform["runtimes"]["payment"]
    await payment.stop()

    orders = platform["order"]
    order_id = await place(orders, "inproc-dead-payment")
    order = await settle(orders, order_id)
    assert order["status"] == "REQUIRES_ATTENTION"
    assert order["stuck_in"] == "REFUNDING_PAYMENT"
    held = (await platform["inventory"].get("/products/KB-MECH-01")).json()
    assert held["reserved"] == 1  # still held: the refund has not happened yet

    revived = payment_runtime(payment.settings)  # type: ignore[arg-type]
    platform["runtimes"]["payment"] = revived
    await revived.start()

    order = await settle(orders, order_id, until="CANCELLED")
    assert order["failure_reason"] == "payment did not answer in time"
    async with revived.sessionmaker() as s:
        status = await s.scalar(select(payments.c.status))
    # Either the refund voided the payment first, or the late charge ran and was refunded.
    assert status in {"VOIDED", "REFUNDED"}
    await asyncio.sleep(0.5)
    product = (await platform["inventory"].get("/products/KB-MECH-01")).json()
    assert product["reserved"] == 0
    kinds = [e["kind"] for e in (await orders.get(f"/orders/{order_id}")).json()["timeline"]]
    assert "ignored" in kinds  # the late charge's answer was not acted on
