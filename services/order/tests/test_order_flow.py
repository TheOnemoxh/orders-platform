"""Order API + orchestrator against a real Postgres (the broker is replaced by direct calls)."""

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import select, update

from opkit.envelope import Envelope, Kind, event
from opkit.service import ServiceRuntime
from opkit.tables import outbox
from order_service.main import build_app
from order_service.models import Saga
from order_service.orchestrator import sweep_timeouts
from order_service.settings import Settings

MIGRATIONS = Path(__file__).parents[1] / "order_service" / "migrations"
BODY = {
    "customer_id": "samuel",
    "items": [{"sku": "KB-MECH-01", "quantity": 2}, {"sku": "CAM-HD-01", "quantity": 1}],
    "shipping_address": {"line1": "Cra 7", "city": "Bogota", "country": "CO"},
}


@pytest.fixture
async def ctx(make_db):  # type: ignore[no-untyped-def]
    url = await make_db(MIGRATIONS)
    settings = Settings(database_url=url, step_timeout_seconds=5, retry_delays=(0.5, 1, 2))
    app = build_app(settings, start_runtime=False)
    runtime: ServiceRuntime = app.state.runtime
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client, runtime
    await runtime.engine.dispose()


async def staged(runtime: ServiceRuntime) -> list[dict[str, Any]]:
    async with runtime.sessionmaker() as s:
        rows = await s.execute(select(outbox.c.message).order_by(outbox.c.created_at))
        return [r.message for r in rows]


async def reply(
    runtime: ServiceRuntime, cause: dict[str, Any], type_: str, **payload: Any
) -> Envelope:
    cause_envelope = Envelope.model_validate(cause)
    payload = {"order_id": str(cause_envelope.correlation_id), **payload}
    envelope = cause_envelope.reply(Kind.EVENT, type_, "test", payload)
    await runtime.handle(envelope)
    return envelope


async def test_create_order_starts_the_saga(ctx) -> None:  # type: ignore[no-untyped-def]
    client, runtime = ctx
    r = await client.post("/orders", json=BODY, headers={"Idempotency-Key": "key-create-1"})
    assert r.status_code == 202
    order = r.json()
    assert r.headers["Location"] == f"/orders/{order['id']}"
    assert order["status"] == "PENDING"
    assert order["saga_state"] == "RESERVING_INVENTORY"
    assert [i["sku"] for i in order["items"]] == ["CAM-HD-01", "KB-MECH-01"]

    messages = await staged(runtime)
    assert [m["type"] for m in messages] == ["inventory.reserve"]
    assert messages[0]["correlation_id"] == order["id"]


async def test_same_idempotency_key_returns_the_same_order(ctx) -> None:  # type: ignore[no-untyped-def]
    client, runtime = ctx
    headers = {"Idempotency-Key": "key-retry-123"}
    first = await client.post("/orders", json=BODY, headers=headers)
    again = await client.post("/orders", json=BODY, headers=headers)
    assert again.status_code == 200
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.json()["id"] == first.json()["id"]
    assert len(await staged(runtime)) == 1  # the saga was started once

    changed_body = {**BODY, "items": [{"sku": "KB-MECH-01", "quantity": 9}]}
    changed = await client.post("/orders", json=changed_body, headers=headers)
    assert changed.status_code == 422

    # Keys are scoped to the customer: someone else may use the same key.
    other = await client.post("/orders", json={**BODY, "customer_id": "x"}, headers=headers)
    assert other.status_code == 202 and other.json()["id"] != first.json()["id"]


async def test_concurrent_retries_create_exactly_one_order(ctx) -> None:  # type: ignore[no-untyped-def]
    client, _ = ctx
    headers = {"Idempotency-Key": "key-concurrent"}
    responses = await asyncio.gather(
        *(client.post("/orders", json=BODY, headers=headers) for _ in range(8))
    )
    assert sorted(r.status_code for r in responses) == [200] * 7 + [202]
    assert len({r.json()["id"] for r in responses}) == 1


@pytest.mark.parametrize(
    ("body", "headers"),
    [
        (BODY, {}),  # missing Idempotency-Key
        (
            {**BODY, "items": [{"sku": "KB-MECH-01", "quantity": 1}] * 2},
            {"Idempotency-Key": "key-dup-sku"},
        ),
        ({**BODY, "items": []}, {"Idempotency-Key": "key-no-items"}),
        (
            {**BODY, "items": [{"sku": "KB-MECH-01", "quantity": 0}]},
            {"Idempotency-Key": "key-qty-0"},
        ),
        (
            {**BODY, "shipping_address": {**BODY["shipping_address"], "country": "Colombia"}},
            {"Idempotency-Key": "key-country"},
        ),
    ],
)
async def test_rejects_invalid_requests(ctx, body, headers) -> None:  # type: ignore[no-untyped-def]
    client, _ = ctx
    assert (await client.post("/orders", json=body, headers=headers)).status_code == 422


async def test_full_happy_path_through_the_inbox(ctx) -> None:  # type: ignore[no-untyped-def]
    client, runtime = ctx
    order_id = (
        await client.post("/orders", json=BODY, headers={"Idempotency-Key": "key-happy"})
    ).json()["id"]

    reserve = (await staged(runtime))[-1]
    priced = [
        {"sku": "CAM-HD-01", "name": "Webcam", "quantity": 1, "unit_price_cents": 5900},
        {"sku": "KB-MECH-01", "name": "Keyboard", "quantity": 2, "unit_price_cents": 8900},
    ]
    await reply(runtime, reserve, "inventory.reserved", total_cents=23700, items=priced)
    charge = (await staged(runtime))[-1]
    assert charge["type"] == "payment.charge" and charge["payload"]["amount_cents"] == 23700

    await reply(runtime, charge, "payment.charged", payment_id="pay_1")
    schedule = (await staged(runtime))[-1]
    assert schedule["type"] == "shipping.schedule"
    assert schedule["payload"]["address"]["country"] == "CO"

    await reply(
        runtime,
        schedule,
        "shipping.scheduled",
        shipment_id="shp_1",
        tracking_number="T1",
        carrier="UPS",
    )
    assert (await staged(runtime))[-1]["type"] == "order.confirmed"

    order = (await client.get(f"/orders/{order_id}")).json()
    assert order["status"] == "CONFIRMED"
    assert order["total_cents"] == 23700
    assert order["payment_id"] == "pay_1" and order["tracking_number"] == "T1"
    assert order["finished_at"] is not None
    assert [i["unit_price_cents"] for i in order["items"]] == [5900, 8900]
    kinds = [e["kind"] for e in order["timeline"]]
    assert kinds.count("command") == 3 and kinds.count("reply") == 3 and kinds[-1] == "event"


async def test_redelivered_reply_has_no_second_effect(ctx) -> None:  # type: ignore[no-untyped-def]
    client, runtime = ctx
    order_id = (
        await client.post("/orders", json=BODY, headers={"Idempotency-Key": "key-dupe"})
    ).json()["id"]
    reserve = (await staged(runtime))[-1]
    envelope = await reply(runtime, reserve, "inventory.reserved", total_cents=100, items=[])
    await runtime.handle(envelope)  # the broker delivered the very same message again
    await runtime.handle(envelope)
    assert [m["type"] for m in await staged(runtime)] == ["inventory.reserve", "payment.charge"]
    timeline = (await client.get(f"/orders/{order_id}")).json()["timeline"]
    assert [e["kind"] for e in timeline].count("reply") == 1


async def test_payment_decline_compensates_and_cancels(ctx) -> None:  # type: ignore[no-untyped-def]
    client, runtime = ctx
    order_id = (
        await client.post("/orders", json=BODY, headers={"Idempotency-Key": "key-decline"})
    ).json()["id"]
    await reply(runtime, (await staged(runtime))[-1], "inventory.reserved", total_cents=1, items=[])
    await reply(runtime, (await staged(runtime))[-1], "payment.declined", reason="card declined")
    release = (await staged(runtime))[-1]
    assert release["type"] == "inventory.release"
    await reply(runtime, release, "inventory.released")

    order = (await client.get(f"/orders/{order_id}")).json()
    assert order["status"] == "CANCELLED"
    assert order["failure_reason"] == "payment declined: card declined"
    cancelled = (await staged(runtime))[-1]
    assert cancelled["type"] == "order.cancelled"
    assert cancelled["payload"]["reason"] == "payment declined: card declined"


async def test_stale_reply_is_logged_and_ignored(ctx) -> None:  # type: ignore[no-untyped-def]
    client, runtime = ctx
    order_id = (
        await client.post("/orders", json=BODY, headers={"Idempotency-Key": "key-stale"})
    ).json()["id"]
    reserve = (await staged(runtime))[-1]
    await reply(runtime, reserve, "payment.charged", payment_id="pay_late")
    order = (await client.get(f"/orders/{order_id}")).json()
    assert order["saga_state"] == "RESERVING_INVENTORY"
    assert order["timeline"][-1]["kind"] == "ignored"


async def test_reply_for_unknown_order_is_dropped(ctx) -> None:  # type: ignore[no-untyped-def]
    _, runtime = ctx
    unknown = UUID(int=1)
    await runtime.handle(
        event("payment.charged", unknown, "test", {"order_id": str(unknown), "payment_id": "p"})
    )
    assert await staged(runtime) == []


async def test_sweeper_compensates_sagas_past_their_deadline(ctx) -> None:  # type: ignore[no-untyped-def]
    client, runtime = ctx
    order_id = (
        await client.post("/orders", json=BODY, headers={"Idempotency-Key": "key-timeout"})
    ).json()["id"]
    await reply(runtime, (await staged(runtime))[-1], "inventory.reserved", total_cents=1, items=[])

    async with runtime.sessionmaker() as s, s.begin():
        await s.execute(update(Saga).values(deadline_at=datetime.now(UTC) - timedelta(seconds=1)))
    handled = await sweep_timeouts(
        runtime.sessionmaker, step_timeout=timedelta(seconds=5), max_compensation_attempts=3
    )
    assert handled == 1
    order = (await client.get(f"/orders/{order_id}")).json()
    assert order["saga_state"] == "REFUNDING_PAYMENT"
    assert order["failure_reason"] == "payment did not answer in time"
    assert (await staged(runtime))[-1]["type"] == "payment.refund"
    # Not yet due again: nothing happens on the next sweep.
    assert (
        await sweep_timeouts(
            runtime.sessionmaker, step_timeout=timedelta(seconds=5), max_compensation_attempts=3
        )
        == 0
    )


async def test_list_and_404(ctx) -> None:  # type: ignore[no-untyped-def]
    client, _ = ctx
    await client.post("/orders", json=BODY, headers={"Idempotency-Key": "key-list-1"})
    await client.post("/orders", json=BODY, headers={"Idempotency-Key": "key-list-2"})
    assert len((await client.get("/orders")).json()) == 2
    assert (await client.get("/orders", params={"status": "confirmed"})).json() == []
    assert (await client.get(f"/orders/{UUID(int=0)}")).status_code == 404


async def test_health_endpoints(ctx) -> None:  # type: ignore[no-untyped-def]
    client, _ = ctx
    assert (await client.get("/healthz")).json() == {"status": "ok"}
    ready = await client.get("/readyz")
    assert ready.status_code == 503  # database is fine, but the broker was never connected
    assert ready.json()["database"] == "ok"
    assert "http_requests_total" in (await client.get("/metrics")).text


async def test_event_stream_replays_the_saga_log(ctx) -> None:  # type: ignore[no-untyped-def]
    from order_service.api import stream_events

    client, runtime = ctx
    order_id = (
        await client.post("/orders", json=BODY, headers={"Idempotency-Key": "key-sse-1"})
    ).json()["id"]

    class FakeRequest:
        """Stays connected for a few polls, then hangs up like a closed browser tab."""

        def __init__(self) -> None:
            self.app = type("App", (), {"state": type("State", (), {"runtime": runtime})})()
            self.polls = 0

        async def is_disconnected(self) -> bool:
            self.polls += 1
            return self.polls > 2

    response = await stream_events(FakeRequest(), after=0, last_event_id=None)  # type: ignore[arg-type]
    chunks = [chunk async for chunk in response.body_iterator]
    events = [c for c in chunks if str(c).startswith("id: ")]
    assert chunks[0] == "retry: 2000\n\n"
    assert len(events) == 2  # "order accepted" + the inventory.reserve command
    assert f'"order_id": "{order_id}"' in str(events[0])
    assert '"order_status": "PENDING"' in str(events[1])

    # Without a cursor the stream starts at "now" and only sends what happens next.
    response = await stream_events(FakeRequest(), after=None, last_event_id=None)  # type: ignore[arg-type]
    assert [c for c in [c async for c in response.body_iterator] if str(c).startswith("id: ")] == []


async def test_event_hub_polls_once_for_every_subscriber(ctx) -> None:  # type: ignore[no-untyped-def]
    from order_service.events import SagaEventHub, TooManySubscribersError

    client, runtime = ctx
    hub = SagaEventHub(runtime.sessionmaker, max_subscribers=2)
    a, b = hub.stream(None), hub.stream(None)
    first_a, first_b = asyncio.ensure_future(anext(a)), asyncio.ensure_future(anext(b))
    await asyncio.sleep(0.05)  # both subscribed, both waiting
    assert hub.subscribers == 2
    with pytest.raises(TooManySubscribersError):
        hub.subscribe()

    await client.post("/orders", json=BODY, headers={"Idempotency-Key": "key-hub-1"})
    assert await hub.poll_once() == 2  # one query, fanned out to both
    event_a, event_b = await first_a, await first_b
    assert event_a == event_b and '"saga_state": "RESERVING_INVENTORY"' in event_a[1]
    await a.aclose()
    await b.aclose()
    assert hub.subscribers == 0
    assert await hub.poll_once() == 0  # nobody listening: no query at all


async def test_confirmed_order_can_be_cancelled_and_operator_can_resume(ctx) -> None:  # type: ignore[no-untyped-def]
    client, runtime = ctx
    order_id = (
        await client.post("/orders", json=BODY, headers={"Idempotency-Key": "key-cancel-1"})
    ).json()["id"]
    await reply(runtime, (await staged(runtime))[-1], "inventory.reserved", total_cents=1, items=[])
    await reply(runtime, (await staged(runtime))[-1], "payment.charged", payment_id="p1")
    await reply(
        runtime,
        (await staged(runtime))[-1],
        "shipping.scheduled",
        shipment_id="s1",
        tracking_number="T1",
        carrier="UPS",
    )
    assert (await client.get(f"/orders/{order_id}")).json()["status"] == "CONFIRMED"

    r = await client.post(f"/orders/{order_id}/cancel", json={"reason": "changed my mind"})
    assert r.status_code == 202, r.text
    assert r.json()["saga_state"] == "CANCELLING_SHIPMENT" and r.json()["finished_at"] is None
    assert (await staged(runtime))[-1]["type"] == "shipping.cancel"
    again = await client.post(f"/orders/{order_id}/cancel")
    assert again.status_code == 409
    assert (await client.post(f"/orders/{uuid4()}/cancel")).status_code == 404

    # The shipping service never answers: retries run out and a person is asked.
    for _ in range(2):
        async with runtime.sessionmaker() as s, s.begin():
            await s.execute(update(Saga).values(deadline_at=datetime.now(UTC)))
        await sweep_timeouts(
            runtime.sessionmaker,
            step_timeout=timedelta(seconds=5),
            max_compensation_attempts=2,
            retry_backoff=(60,),
        )
    stuck = (await client.get("/admin/sagas")).json()
    assert [(s["order_id"], s["stuck_in"]) for s in stuck] == [(order_id, "CANCELLING_SHIPMENT")]

    resumed = await client.post(f"/admin/orders/{order_id}/resume")
    assert resumed.status_code == 202, resumed.text
    assert resumed.json()["saga_state"] == "CANCELLING_SHIPMENT"
    assert (await client.post(f"/admin/orders/{order_id}/resume")).status_code == 409

    await reply(runtime, (await staged(runtime))[-1], "shipping.cancelled")
    await reply(runtime, (await staged(runtime))[-1], "payment.refunded")
    await reply(runtime, (await staged(runtime))[-1], "inventory.released")
    order = (await client.get(f"/orders/{order_id}")).json()
    assert order["status"] == "CANCELLED" and order["failure_reason"] == "changed my mind"
    assert "manual" in [e["kind"] for e in order["timeline"]]


async def test_admin_routes_need_the_key_when_one_is_configured(make_db) -> None:  # type: ignore[no-untyped-def]
    url = await make_db(MIGRATIONS)
    settings = Settings(database_url=url, retry_delays=(1,), admin_api_key="s3cret-key")
    app = build_app(settings, start_runtime=False)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (await client.get("/admin/sagas")).status_code == 401
        wrong = await client.get("/admin/sagas", headers={"X-Admin-Key": "nope"})
        assert wrong.status_code == 401
        ok = await client.get("/admin/sagas", headers={"X-Admin-Key": "s3cret-key"})
        assert ok.status_code == 200 and ok.json() == []
        config = (await client.get("/config")).json()
        assert config["step_timeout_seconds"] == 10 and config["retry_delays"] == [1]
    await app.state.runtime.engine.dispose()


def test_step_timeout_must_outlast_the_retry_queues() -> None:
    with pytest.raises(ValueError, match="sum\\(retry_delays\\)"):
        Settings(step_timeout_seconds=5, retry_delays=(2, 4))
