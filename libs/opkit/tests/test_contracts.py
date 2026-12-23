"""Contract tests: what the orchestrator sends is exactly what participants accept.

The in-process integration suite then runs every handler with validation switched on, so
a participant whose replies drift from the contract fails there too.
"""

import importlib.util
from pathlib import Path
from uuid import uuid4

import pytest

from opkit import contracts
from opkit.contracts import NonRetryableError
from opkit.envelope import Kind, command, event
from order_service import saga

ROOT = Path(__file__).parents[3]
ORDER = saga.SagaData(
    order_id=uuid4(),
    customer_id="ana",
    items=[{"sku": "KB-MECH-01", "quantity": 2}],
    shipping_address={"line1": "Cra 7", "city": "Bogota", "country": "CO"},
    currency="USD",
    state=saga.SagaState.RESERVING_INVENTORY,
    amount_cents=17800,
)

# Golden replies, as each participant builds them.
REPLIES = {
    "inventory.reserved": {
        "total_cents": 17800,
        "items": [
            {"sku": "KB-MECH-01", "name": "Keyboard", "quantity": 2, "unit_price_cents": 8900}
        ],
    },
    "payment.charged": {"payment_id": "pay_1"},
    "shipping.scheduled": {
        "shipment_id": "shp_1",
        "tracking_number": "UPS0000000001",
        "carrier": "UPS",
        "eta": "2026-12-26",
    },
    "shipping.failed": {"reason": "no carrier delivers to AQ"},
    "shipping.cancelled": {},
    "payment.refunded": {},
    "inventory.released": {},
}


def every_step() -> list[saga.Step]:
    """Walk the saga down every path and collect each step it takes."""
    s = saga.SagaState
    order_id = str(ORDER.order_id)
    steps = [saga.start(ORDER)]
    walk = [
        (s.RESERVING_INVENTORY, "inventory.reserved"),
        (s.CHARGING_PAYMENT, "payment.charged"),
        (s.SCHEDULING_SHIPMENT, "shipping.scheduled"),
        (s.SCHEDULING_SHIPMENT, "shipping.failed"),
        (s.CANCELLING_SHIPMENT, "shipping.cancelled"),
        (s.REFUNDING_PAYMENT, "payment.refunded"),
        (s.RELEASING_INVENTORY, "inventory.released"),
    ]
    for state, reply in walk:
        step = saga.on_reply(
            saga.SagaData(**{**ORDER.__dict__, "state": state}),
            reply,
            {"order_id": order_id, **REPLIES[reply]},
        )
        assert step is not None
        steps.append(step)
    stuck = saga.SagaData(**{**ORDER.__dict__, "state": s.REFUNDING_PAYMENT})
    steps.append(saga.on_timeout(stuck, max_compensation_attempts=1))  # type: ignore[arg-type]
    confirmed = saga.SagaData(**{**ORDER.__dict__, "state": s.CONFIRMED})
    steps.append(saga.cancel(confirmed))  # type: ignore[arg-type]
    return steps


def test_every_message_the_orchestrator_sends_meets_its_contract() -> None:
    seen = set()
    for step in every_step():
        for type_, payload in step.commands:
            contracts.validate(command(type_, ORDER.order_id, "order-service", payload))
            seen.add(f"cmd.{type_}")
        for type_, payload in step.events:
            contracts.validate(event(type_, ORDER.order_id, "order-service", payload))
            seen.add(f"evt.{type_}")
    assert {f"cmd.{t}" for t in contracts.COMMANDS} <= seen  # every command was exercised


@pytest.mark.parametrize(("type_", "payload"), sorted(REPLIES.items()))
def test_golden_replies_meet_their_contract(type_: str, payload: dict) -> None:  # type: ignore[type-arg]
    order_id = uuid4()
    contracts.validate(event(type_, order_id, "x", {"order_id": str(order_id), **payload}))


@pytest.mark.parametrize(
    "payload",
    [
        {"items": [{"sku": "KB-MECH-01", "quantity": 1}]},  # no order_id
        {"order_id": "not-a-uuid", "items": [{"sku": "KB-MECH-01", "quantity": 1}]},
        {"order_id": str(uuid4()), "items": [{"sku": "KB-MECH-01", "quantity": -3}]},
        {"order_id": str(uuid4()), "items": []},
    ],
)
def test_broken_payloads_are_not_retried(payload: dict) -> None:  # type: ignore[type-arg]
    with pytest.raises(NonRetryableError, match="breaks its contract"):
        contracts.validate(command("inventory.reserve", uuid4(), "order-service", payload))


def test_charge_needs_a_positive_amount_in_a_known_currency() -> None:
    base = {"order_id": str(uuid4()), "customer_id": "ana", "currency": "USD"}
    for bad in ({"amount_cents": 0}, {"amount_cents": 100, "currency": "XXX"}):
        with pytest.raises(NonRetryableError):
            contracts.validate(command("payment.charge", uuid4(), "order-service", {**base, **bad}))


def test_only_the_orchestrator_may_send_commands() -> None:
    payload = {"order_id": str(uuid4())}
    with pytest.raises(NonRetryableError, match="may only be sent by order-service"):
        contracts.validate(command("payment.refund", uuid4(), "intruder", payload))


def test_unknown_types_pass_through() -> None:
    assert contracts.validate(event("test.anything", uuid4(), "x", {})) is None
    assert contracts.contract_for(Kind.EVENT, "test.anything") is None


def test_asyncapi_document_matches_the_contracts() -> None:
    spec = importlib.util.spec_from_file_location("asyncapi", ROOT / "scripts" / "asyncapi.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    committed = (ROOT / "docs" / "asyncapi.json").read_text()
    assert committed == module.render(), "run: uv run python scripts/asyncapi.py"
