from datetime import date
from functools import partial
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import select, update

from opkit.envelope import Envelope, command
from opkit.tables import outbox
from shipping_service import handlers
from shipping_service.main import build_app
from shipping_service.models import chaos
from shipping_service.settings import Settings

MIGRATIONS = Path(__file__).parents[1] / "shipping_service" / "migrations"
schedule = partial(handlers.schedule, unsupported=Settings().unsupported)


@pytest.fixture
async def sessions(make_db, sessions_for):  # type: ignore[no-untyped-def]
    return sessions_for(await make_db(MIGRATIONS))


def schedule_cmd(order_id: UUID, country: str = "CO") -> Envelope:
    return command(
        "shipping.schedule",
        order_id,
        "order-service",
        {
            "order_id": str(order_id),
            "address": {"line1": "x", "city": "y", "country": country},
            "items": [],
        },
    )


def cancel_cmd(order_id: UUID) -> Envelope:
    return command("shipping.cancel", order_id, "order-service", {"order_id": str(order_id)})


async def run(sessions, handler, envelope: Envelope) -> dict[str, Any]:  # type: ignore[no-untyped-def]
    async with sessions() as s, s.begin():
        await handler(s, envelope)
    async with sessions() as s:
        row = (
            await s.execute(
                select(outbox.c.message).where(
                    outbox.c.message["causation_id"].astext == str(envelope.message_id)
                )
            )
        ).one()
    return row.message  # type: ignore[no-any-return]


def test_settings_parse_unsupported_countries() -> None:
    assert Settings(unsupported_countries="aq, kp,").unsupported == frozenset({"AQ", "KP"})


@pytest.mark.parametrize(
    ("country", "carrier", "days"),
    [("CO", "Coordinadora", 2), ("US", "UPS", 3), ("MX", "DHL Express", 7)],
)
def test_carrier_plan(country: str, carrier: str, days: int) -> None:
    assert handlers.plan(country, date(2026, 1, 1)) == (carrier, date(2026, 1, 1 + days))


async def test_schedule_is_idempotent(sessions) -> None:  # type: ignore[no-untyped-def]
    order = uuid4()
    first = await run(sessions, schedule, schedule_cmd(order))
    again = await run(sessions, schedule, schedule_cmd(order))
    assert first["type"] == "shipping.scheduled"
    assert first["payload"]["tracking_number"] == again["payload"]["tracking_number"]
    assert first["payload"]["tracking_number"].startswith("COO")


async def test_unsupported_country_fails(sessions) -> None:  # type: ignore[no-untyped-def]
    order = uuid4()
    reply = await run(sessions, schedule, schedule_cmd(order, "AQ"))
    assert reply == reply | {"type": "shipping.failed"}
    assert reply["payload"]["reason"] == "no carrier delivers to AQ"
    assert (await run(sessions, schedule, schedule_cmd(order)))["type"] == "shipping.failed"


async def test_cancel_before_schedule_blocks_it(sessions) -> None:  # type: ignore[no-untyped-def]
    order = uuid4()
    assert (await run(sessions, handlers.cancel, cancel_cmd(order)))["type"] == "shipping.cancelled"
    assert (await run(sessions, schedule, schedule_cmd(order)))["type"] == "shipping.failed"


async def test_cancel_after_schedule(sessions) -> None:  # type: ignore[no-untyped-def]
    order = uuid4()
    await run(sessions, schedule, schedule_cmd(order))
    await run(sessions, handlers.cancel, cancel_cmd(order))
    reply = await run(sessions, schedule, schedule_cmd(order))
    assert reply["payload"]["reason"] == "cancelled by order saga"


async def test_chaos_fail_all(sessions) -> None:  # type: ignore[no-untyped-def]
    async with sessions() as s, s.begin():
        await s.execute(update(chaos).values(fail_all=True))
    reply = await run(sessions, schedule, schedule_cmd(uuid4()))
    assert reply["payload"]["reason"] == "carrier network unavailable"


async def test_api(make_db) -> None:  # type: ignore[no-untyped-def]
    app = build_app(Settings(database_url=await make_db(MIGRATIONS)), start_runtime=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        assert (await c.put("/admin/chaos", json={"fail_all": True})).json()["fail_all"] is True
        assert (await c.get("/admin/chaos")).json()["fail_all"] is True
        order = uuid4()
        await run(app.state.runtime.sessionmaker, schedule, schedule_cmd(order))
        assert (await c.get(f"/shipments/{order}")).json()["status"] == "FAILED"
        assert (await c.get(f"/shipments/{uuid4()}")).status_code == 404
    await app.state.runtime.engine.dispose()
