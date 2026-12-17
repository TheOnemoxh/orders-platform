"""End-to-end tests against the running docker compose stack (``make e2e``).

Beyond the happy path, these tests break things on purpose - random processor failures,
a stopped payment service, a killed orchestrator - and then check *invariants* across all
services instead of one expected outcome: whatever happened, money and stock must agree.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import uuid
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest

pytestmark = pytest.mark.e2e

URLS = {
    name: os.environ.get(f"{name.upper()}_URL", f"http://localhost:{port}")
    for name, port in [
        ("order", 8001),
        ("inventory", 8002),
        ("payment", 8003),
        ("shipping", 8004),
        ("notification", 8005),
    ]
}
ADDRESS = {"line1": "Cra 7 # 72-41", "city": "Bogota", "country": "CO"}


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True)


@pytest.fixture
async def api() -> AsyncIterator[dict[str, httpx.AsyncClient]]:
    clients = {
        name: httpx.AsyncClient(base_url=url, timeout=10, trust_env=False)
        for name, url in URLS.items()
    }
    yield clients
    await clients["payment"].put("/admin/chaos", json={})
    await clients["shipping"].put("/admin/chaos", json={})
    for client in clients.values():
        await client.aclose()


async def wait_ready(client: httpx.AsyncClient, timeout: float = 60) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        try:
            if (await client.get("/readyz")).status_code == 200:
                return
        except httpx.TransportError:
            pass
        await asyncio.sleep(0.5)
    raise AssertionError("service did not become ready")


async def place(api: dict[str, httpx.AsyncClient], **overrides: Any) -> str:
    body = {
        "customer_id": "e2e",
        "items": [{"sku": "MS-ERGO-02", "quantity": 1}],
        "shipping_address": ADDRESS,
    } | overrides
    key = f"e2e-{uuid.uuid4()}"
    r = await api["order"].post("/orders", json=body, headers={"Idempotency-Key": key})
    assert r.status_code == 202, r.text
    return str(r.json()["id"])


async def settle(
    api: dict[str, httpx.AsyncClient], order_ids: list[str], timeout: float = 90
) -> list[dict[str, Any]]:
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        orders = [(await api["order"].get(f"/orders/{i}")).json() for i in order_ids]
        if all(o["status"] != "PENDING" for o in orders):
            return orders
        if asyncio.get_running_loop().time() > deadline:
            stuck = [o["saga_state"] for o in orders if o["status"] == "PENDING"]
            raise AssertionError(f"orders still running: {stuck}")
        await asyncio.sleep(0.5)


async def status_of(client: httpx.AsyncClient, path: str) -> str | None:
    r = await client.get(path)
    return None if r.status_code == 404 else str(r.json()["status"])


async def assert_consistent(
    api: dict[str, httpx.AsyncClient], orders: list[dict[str, Any]]
) -> None:
    """Money, stock and shipments agree with every order's final status."""
    for order in orders:
        oid = order["id"]
        payment = await status_of(api["payment"], f"/payments/{oid}")
        reservation = await status_of(api["inventory"], f"/reservations/{oid}")
        shipment = await status_of(api["shipping"], f"/shipments/{oid}")
        if order["status"] == "CONFIRMED":
            assert (payment, shipment) == ("CHARGED", "SCHEDULED"), order
            for _ in range(20):  # the commit happens asynchronously on order.confirmed
                if reservation == "COMMITTED":
                    break
                await asyncio.sleep(0.25)
                reservation = await status_of(api["inventory"], f"/reservations/{oid}")
            assert reservation == "COMMITTED", order
        else:
            assert order["status"] == "CANCELLED", order
            assert payment in (None, "DECLINED", "REFUNDED", "VOIDED"), (order, payment)
            assert reservation in (None, "RELEASED", "REJECTED"), (order, reservation)
            assert shipment in (None, "FAILED", "CANCELLED"), (order, shipment)
    for product in (await api["inventory"].get("/products")).json():
        assert product["reserved"] == 0, product


async def test_every_saga_path(api) -> None:  # type: ignore[no-untyped-def]
    ids = [
        await place(api),
        await place(api, customer_id="ana+decline"),
        await place(api, shipping_address={**ADDRESS, "country": "AQ"}),
        await place(api, items=[{"sku": "GPU-RTX-LTD", "quantity": 99}]),
    ]
    orders = await settle(api, ids)
    assert [o["status"] for o in orders] == ["CONFIRMED", "CANCELLED", "CANCELLED", "CANCELLED"]
    await assert_consistent(api, orders)

    await asyncio.sleep(1)
    notes = (await api["notification"].get("/notifications", params={"order_id": ids[0]})).json()
    assert [n["template"] for n in notes] == ["order_confirmed"]


async def test_idempotent_retries_over_http(api) -> None:  # type: ignore[no-untyped-def]
    body = {
        "customer_id": "e2e",
        "items": [{"sku": "CAM-HD-01", "quantity": 1}],
        "shipping_address": ADDRESS,
    }
    headers = {"Idempotency-Key": f"e2e-{uuid.uuid4()}"}
    responses = await asyncio.gather(
        *(api["order"].post("/orders", json=body, headers=headers) for _ in range(10))
    )
    assert len({r.json()["id"] for r in responses}) == 1
    assert sorted(r.status_code for r in responses).count(202) == 1


async def test_chaos_random_processor_failures(api) -> None:  # type: ignore[no-untyped-def]
    await api["payment"].put("/admin/chaos", json={"failure_rate": 0.3})
    ids = [await place(api) for _ in range(15)]
    orders = await settle(api, ids)
    await api["payment"].put("/admin/chaos", json={})
    assert sum(o["status"] == "CONFIRMED" for o in orders) >= 10  # retries absorb most failures
    await assert_consistent(api, orders)


async def test_chaos_payment_service_down_then_back(api) -> None:  # type: ignore[no-untyped-def]
    compose("stop", "payment")
    try:
        ids = [await place(api) for _ in range(5)]
        await asyncio.sleep(2)
    finally:
        compose("start", "payment")
    await wait_ready(api["payment"])
    orders = await settle(api, ids)
    await assert_consistent(api, orders)


async def test_chaos_orchestrator_killed_mid_saga(api) -> None:  # type: ignore[no-untyped-def]
    await api["shipping"].put("/admin/chaos", json={"latency_ms": 1500})
    ids = [await place(api) for _ in range(5)]
    compose("kill", "order")  # SIGKILL: no graceful shutdown, outbox rows may be unpublished
    compose("start", "order")
    await wait_ready(api["order"])
    orders = await settle(api, ids)
    await api["shipping"].put("/admin/chaos", json={})
    assert all(o["status"] in ("CONFIRMED", "CANCELLED") for o in orders)
    await assert_consistent(api, orders)
