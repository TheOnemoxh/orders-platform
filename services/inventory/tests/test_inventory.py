import asyncio
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import select, update
from sqlalchemy.exc import DBAPIError

from inventory_service import handlers
from inventory_service.main import build_app
from inventory_service.models import products
from inventory_service.settings import Settings
from opkit.envelope import Envelope, command, event
from opkit.tables import outbox

MIGRATIONS = Path(__file__).parents[1] / "inventory_service" / "migrations"


@pytest.fixture
async def sessions(make_db, sessions_for):  # type: ignore[no-untyped-def]
    return sessions_for(await make_db(MIGRATIONS))


def reserve_cmd(order_id: UUID, *items: tuple[str, int]) -> Envelope:
    return command(
        "inventory.reserve",
        order_id,
        "order-service",
        {"order_id": str(order_id), "items": [{"sku": s, "quantity": q} for s, q in items]},
    )


def release_cmd(order_id: UUID) -> Envelope:
    return command("inventory.release", order_id, "order-service", {"order_id": str(order_id)})


async def run(sessions, handler, envelope: Envelope) -> dict[str, Any]:  # type: ignore[no-untyped-def]
    """Run a handler in its own transaction and return the reply it staged."""
    async with sessions() as s, s.begin():
        await handler(s, envelope)
    async with sessions() as s:
        row = (
            await s.execute(
                select(outbox.c.message).where(
                    outbox.c.message["causation_id"].astext == str(envelope.message_id)
                )
            )
        ).first()
    return row.message if row else {}


async def stock(sessions, sku: str) -> tuple[int, int]:  # type: ignore[no-untyped-def]
    async with sessions() as s:
        row = (await s.execute(select(products).where(products.c.sku == sku))).one()
    return row.stock_on_hand, row.reserved


async def test_reserve_prices_items_and_holds_stock(sessions) -> None:  # type: ignore[no-untyped-def]
    order = uuid4()
    reply = await run(
        sessions, handlers.reserve, reserve_cmd(order, ("KB-MECH-01", 2), ("CAM-HD-01", 1))
    )
    assert reply["type"] == "inventory.reserved"
    assert reply["correlation_id"] == str(order)
    assert reply["payload"]["total_cents"] == 2 * 8900 + 5900
    assert {i["sku"]: i["unit_price_cents"] for i in reply["payload"]["items"]} == {
        "CAM-HD-01": 5900,
        "KB-MECH-01": 8900,
    }
    assert await stock(sessions, "KB-MECH-01") == (120, 2)


async def test_rejection_is_all_or_nothing(sessions) -> None:  # type: ignore[no-untyped-def]
    reply = await run(
        sessions, handlers.reserve, reserve_cmd(uuid4(), ("CAM-HD-01", 1), ("GPU-RTX-LTD", 4))
    )
    assert reply["type"] == "inventory.rejected"
    assert "insufficient stock for GPU-RTX-LTD" in reply["payload"]["reason"]
    assert await stock(sessions, "CAM-HD-01") == (150, 0)  # the first item was rolled back


async def test_unknown_sku_is_rejected(sessions) -> None:  # type: ignore[no-untyped-def]
    reply = await run(sessions, handlers.reserve, reserve_cmd(uuid4(), ("NOPE-123", 1)))
    assert reply["payload"]["reason"] == "unknown sku NOPE-123"


async def test_reserving_twice_for_the_same_order_holds_stock_once(sessions) -> None:  # type: ignore[no-untyped-def]
    order = uuid4()
    first = await run(sessions, handlers.reserve, reserve_cmd(order, ("MS-ERGO-02", 3)))
    again = await run(sessions, handlers.reserve, reserve_cmd(order, ("MS-ERGO-02", 3)))
    assert first["payload"] == again["payload"]
    assert await stock(sessions, "MS-ERGO-02") == (200, 3)


async def test_release_frees_stock_and_commit_ships_it(sessions) -> None:  # type: ignore[no-untyped-def]
    released, shipped = uuid4(), uuid4()
    await run(sessions, handlers.reserve, reserve_cmd(released, ("DSK-STAND", 5)))
    await run(sessions, handlers.reserve, reserve_cmd(shipped, ("DSK-STAND", 4)))
    assert await stock(sessions, "DSK-STAND") == (15, 9)

    reply = await run(sessions, handlers.release, release_cmd(released))
    assert reply["type"] == "inventory.released"
    await run(sessions, handlers.release, release_cmd(released))  # idempotent
    assert await stock(sessions, "DSK-STAND") == (15, 4)

    confirmed = event("order.confirmed", shipped, "order-service", {"order_id": str(shipped)})
    await run(sessions, handlers.commit, confirmed)
    await run(sessions, handlers.commit, confirmed)
    assert await stock(sessions, "DSK-STAND") == (11, 0)
    # A confirmed order that gets cancelled: the shipped units come back, exactly once.
    await run(sessions, handlers.release, release_cmd(shipped))
    await run(sessions, handlers.release, release_cmd(shipped))
    assert await stock(sessions, "DSK-STAND") == (15, 0)
    await run(sessions, handlers.commit, confirmed)  # a late duplicate changes nothing
    assert await stock(sessions, "DSK-STAND") == (15, 0)


async def test_release_before_reserve_leaves_a_tombstone(sessions) -> None:  # type: ignore[no-untyped-def]
    order = uuid4()
    assert (await run(sessions, handlers.release, release_cmd(order)))[
        "type"
    ] == "inventory.released"
    late = await run(sessions, handlers.reserve, reserve_cmd(order, ("KB-MECH-01", 1)))
    assert late["type"] == "inventory.rejected"
    assert await stock(sessions, "KB-MECH-01") == (120, 0)


async def test_concurrent_orders_never_oversell(sessions) -> None:  # type: ignore[no-untyped-def]
    """20 customers race for the last 3 GPUs: exactly 3 win, the database never goes negative."""

    async def attempt() -> str:
        for _ in range(20):  # the broker would retry ConcurrencyConflictError the same way
            try:
                return (
                    await run(sessions, handlers.reserve, reserve_cmd(uuid4(), ("GPU-RTX-LTD", 1)))
                )["type"]
            except handlers.ConcurrencyConflictError:
                await asyncio.sleep(0.01)
        raise AssertionError("never settled")

    outcomes = await asyncio.gather(*(attempt() for _ in range(20)))
    assert outcomes.count("inventory.reserved") == 3
    assert outcomes.count("inventory.rejected") == 17
    assert await stock(sessions, "GPU-RTX-LTD") == (3, 3)


async def test_database_constraint_refuses_oversell_even_if_code_is_wrong(sessions) -> None:  # type: ignore[no-untyped-def]
    with pytest.raises(DBAPIError):
        async with sessions() as s, s.begin():
            await s.execute(
                update(products).where(products.c.sku == "GPU-RTX-LTD").values(reserved=4)
            )


async def test_api(make_db) -> None:  # type: ignore[no-untyped-def]
    url = await make_db(MIGRATIONS)
    app = build_app(Settings(database_url=url), start_runtime=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        catalog = (await c.get("/products")).json()
        assert len(catalog) == 8 and catalog[0]["price_cents"] <= catalog[-1]["price_cents"]
        assert (await c.get("/products/MN-27-4K")).json()["available"] == 40
        assert (await c.get("/products/NOPE")).status_code == 404

        order = uuid4()
        sessions = app.state.runtime.sessionmaker
        await run(sessions, handlers.reserve, reserve_cmd(order, ("MN-27-4K", 10)))
        assert (await c.get(f"/reservations/{order}")).json()["status"] == "RESERVED"
        assert (await c.get(f"/reservations/{uuid4()}")).status_code == 404

        assert (
            await c.put("/products/MN-27-4K/stock", json={"stock_on_hand": 5})
        ).status_code == 409
        restocked = (await c.put("/products/MN-27-4K/stock", json={"stock_on_hand": 100})).json()
        assert restocked["available"] == 90
        assert (await c.put("/products/NOPE/stock", json={"stock_on_hand": 1})).status_code == 404
    await app.state.runtime.engine.dispose()
