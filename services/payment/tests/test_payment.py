from functools import partial
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import select, update

from opkit.envelope import Envelope, command
from opkit.tables import outbox
from payment_service import handlers
from payment_service.main import build_app
from payment_service.models import chaos
from payment_service.settings import Settings

MIGRATIONS = Path(__file__).parents[1] / "payment_service" / "migrations"
charge = partial(handlers.charge, max_charge_cents=500_000)


@pytest.fixture
async def sessions(make_db, sessions_for):  # type: ignore[no-untyped-def]
    return sessions_for(await make_db(MIGRATIONS))


def charge_cmd(order_id: UUID, amount: int = 17800, customer: str = "samuel") -> Envelope:
    return command(
        "payment.charge",
        order_id,
        "order-service",
        {
            "order_id": str(order_id),
            "customer_id": customer,
            "amount_cents": amount,
            "currency": "USD",
        },
    )


def refund_cmd(order_id: UUID) -> Envelope:
    return command("payment.refund", order_id, "order-service", {"order_id": str(order_id)})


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


@pytest.mark.parametrize(
    ("customer", "amount", "reason"),
    [
        ("ana+decline", 100, "card declined by issuer"),
        ("rich", 500_001, "amount exceeds card limit (5000.00)"),
        ("ok", 500_000, None),
    ],
)
def test_decline_rules(customer: str, amount: int, reason: str | None) -> None:
    assert handlers.decline_reason(customer, amount, 500_000) == reason


async def test_charge_is_idempotent_per_order(sessions) -> None:  # type: ignore[no-untyped-def]
    order = uuid4()
    first = await run(sessions, charge, charge_cmd(order))
    again = await run(sessions, charge, charge_cmd(order))
    assert first["type"] == again["type"] == "payment.charged"
    assert first["payload"]["payment_id"] == again["payload"]["payment_id"]


async def test_declined_charge_stays_declined(sessions) -> None:  # type: ignore[no-untyped-def]
    order = uuid4()
    reply = await run(sessions, charge, charge_cmd(order, customer="x+decline"))
    assert reply["type"] == "payment.declined"
    assert (await run(sessions, charge, charge_cmd(order)))["type"] == "payment.declined"


async def test_refund_then_late_charge_is_declined(sessions) -> None:  # type: ignore[no-untyped-def]
    order = uuid4()
    assert (await run(sessions, handlers.refund, refund_cmd(order)))["type"] == "payment.refunded"
    late = await run(sessions, charge, charge_cmd(order))
    assert late["type"] == "payment.declined"
    assert late["payload"]["reason"] == "voided before it was charged"


async def test_refund_after_charge(sessions) -> None:  # type: ignore[no-untyped-def]
    order = uuid4()
    await run(sessions, charge, charge_cmd(order))
    await run(sessions, handlers.refund, refund_cmd(order))
    await run(sessions, handlers.refund, refund_cmd(order))
    again = await run(sessions, charge, charge_cmd(order))
    assert (
        again["type"] == "payment.declined" and again["payload"]["reason"] == "payment is refunded"
    )


async def test_chaos_failures_raise_for_the_broker_to_retry(sessions) -> None:  # type: ignore[no-untyped-def]
    async with sessions() as s, s.begin():
        await s.execute(update(chaos).values(failure_rate=1.0))
    with pytest.raises(handlers.ProviderUnavailableError):
        async with sessions() as s, s.begin():
            await charge(s, charge_cmd(uuid4()))


async def test_chaos_decline_all(sessions) -> None:  # type: ignore[no-untyped-def]
    async with sessions() as s, s.begin():
        await s.execute(update(chaos).values(decline_all=True))
    reply = await run(sessions, charge, charge_cmd(uuid4()))
    assert reply["payload"]["reason"] == "issuer unavailable"


async def test_api(make_db) -> None:  # type: ignore[no-untyped-def]
    app = build_app(Settings(database_url=await make_db(MIGRATIONS)), start_runtime=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        assert (await c.get("/admin/chaos")).json() == {
            "failure_rate": 0.0,
            "latency_ms": 0,
            "decline_all": False,
        }
        assert (await c.put("/admin/chaos", json={"failure_rate": 2})).status_code == 422
        assert (await c.put("/admin/chaos", json={"latency_ms": 50})).json()["latency_ms"] == 50
        order = uuid4()
        await run(app.state.runtime.sessionmaker, charge, charge_cmd(order))
        assert (await c.get(f"/payments/{order}")).json()["status"] == "CHARGED"
        assert len((await c.get("/payments")).json()) == 1
        assert (await c.get(f"/payments/{uuid4()}")).status_code == 404
    await app.state.runtime.engine.dispose()
