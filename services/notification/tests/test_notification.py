from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from notification_service.handlers import UnknownEventError, money, notify, render
from notification_service.main import build_app
from notification_service.settings import Settings
from opkit.envelope import event

MIGRATIONS = Path(__file__).parents[1] / "notification_service" / "migrations"


def test_money() -> None:
    assert money(1234567, "USD") == "USD 12,345.67"
    assert money(None, None) == "-"


def test_templates() -> None:
    order = uuid4()
    confirmed = render(
        event(
            "order.confirmed",
            order,
            "o",
            {"amount_cents": 100, "currency": "USD", "tracking_number": "T"},
        )
    )
    assert confirmed[:2] == ("email", "order_confirmed")
    assert "USD 1.00" in confirmed[3]
    cancelled = render(event("order.cancelled", order, "o", {"reason": "no stock"}))
    assert cancelled[1] == "order_cancelled" and "no stock" in cancelled[3]
    ops = render(event("order.requires_attention", order, "o", {"stuck_in": "REFUNDING_PAYMENT"}))
    assert ops[0] == "ops" and "REFUNDING_PAYMENT" in ops[3] and "/resume" in ops[3]
    with pytest.raises(UnknownEventError):
        render(event("order.shipped", order, "o", {}))


async def test_one_notification_per_order_and_template(make_db) -> None:  # type: ignore[no-untyped-def]
    app = build_app(Settings(database_url=await make_db(MIGRATIONS)), start_runtime=False)
    sessions = app.state.runtime.sessionmaker
    order = uuid4()
    for _ in range(2):  # the same business event published twice with different ids
        async with sessions() as s, s.begin():
            await notify(
                s, event("order.confirmed", order, "o", {"customer_id": "c", "amount_cents": 1})
            )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        assert len((await c.get("/notifications", params={"order_id": str(order)})).json()) == 1
        assert len((await c.get("/notifications")).json()) == 1
    await app.state.runtime.engine.dispose()
