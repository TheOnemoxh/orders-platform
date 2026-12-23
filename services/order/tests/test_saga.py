"""Every transition of the order saga, without any I/O."""

from dataclasses import replace
from uuid import uuid4

import pytest

from order_service import saga
from order_service.saga import OrderStatus, SagaData, SagaState

S = SagaState


def data(state: SagaState = S.RESERVING_INVENTORY, **kw) -> SagaData:  # type: ignore[no-untyped-def]
    base = SagaData(
        order_id=uuid4(),
        customer_id="c1",
        items=[{"sku": "KB-MECH-01", "quantity": 2}],
        shipping_address={"line1": "x", "city": "Bogota", "country": "CO"},
        currency="USD",
        state=state,
        amount_cents=17800,
    )
    return replace(base, **kw)


def types(messages: tuple[tuple[str, dict], ...]) -> list[str]:  # type: ignore[type-arg]
    return [t for t, _ in messages]


def test_start_reserves_inventory() -> None:
    step = saga.start(data())
    assert step.state is S.RESERVING_INVENTORY
    assert types(step.commands) == ["inventory.reserve"]
    assert step.commands[0][1]["items"] == [{"sku": "KB-MECH-01", "quantity": 2}]
    assert step.order_status is OrderStatus.PENDING


def test_happy_path() -> None:
    d = data()
    step = saga.on_reply(d, "inventory.reserved", {"total_cents": 17800, "items": []})
    assert step and step.state is S.CHARGING_PAYMENT
    assert step.commands[0] == (
        "payment.charge",
        {
            "order_id": str(d.order_id),
            "customer_id": "c1",
            "amount_cents": 17800,
            "currency": "USD",
        },
    )
    assert step.updates["amount_cents"] == 17800

    step = saga.on_reply(data(S.CHARGING_PAYMENT), "payment.charged", {"payment_id": "pay_1"})
    assert step and step.state is S.SCHEDULING_SHIPMENT
    assert types(step.commands) == ["shipping.schedule"]
    assert step.updates["payment_id"] == "pay_1"

    step = saga.on_reply(
        data(S.SCHEDULING_SHIPMENT),
        "shipping.scheduled",
        {"shipment_id": "shp_1", "tracking_number": "UPS1"},
    )
    assert step and step.state is S.CONFIRMED
    assert step.order_status is OrderStatus.CONFIRMED
    assert types(step.events) == ["order.confirmed"]
    assert step.events[0][1]["tracking_number"] == "UPS1"
    assert not step.commands


def test_out_of_stock_cancels_without_compensation() -> None:
    step = saga.on_reply(data(), "inventory.rejected", {"reason": "insufficient stock"})
    assert step and step.state is S.CANCELLED
    assert not step.commands
    assert types(step.events) == ["order.cancelled"]
    assert step.failure_reason == "insufficient stock"


def test_payment_declined_releases_inventory() -> None:
    step = saga.on_reply(data(S.CHARGING_PAYMENT), "payment.declined", {"reason": "nope"})
    assert step and step.state is S.RELEASING_INVENTORY
    assert types(step.commands) == ["inventory.release"]
    assert step.failure_reason == "payment declined: nope"


def test_shipping_failure_refunds_then_releases() -> None:
    step = saga.on_reply(data(S.SCHEDULING_SHIPMENT), "shipping.failed", {"reason": "AQ"})
    assert step and step.state is S.REFUNDING_PAYMENT
    assert types(step.commands) == ["payment.refund"]

    step = saga.on_reply(data(S.REFUNDING_PAYMENT), "payment.refunded", {})
    assert step and step.state is S.RELEASING_INVENTORY
    assert types(step.commands) == ["inventory.release"]

    d = data(S.RELEASING_INVENTORY, failure_reason="shipping failed: AQ")
    step = saga.on_reply(d, "inventory.released", {})
    assert step and step.state is S.CANCELLED
    assert step.events[0][1]["reason"] == "shipping failed: AQ"


def test_cancelled_shipment_continues_compensation() -> None:
    step = saga.on_reply(data(S.CANCELLING_SHIPMENT), "shipping.cancelled", {})
    assert step and step.state is S.REFUNDING_PAYMENT


@pytest.mark.parametrize(
    ("state", "reply"),
    [
        (S.CHARGING_PAYMENT, "inventory.reserved"),  # duplicate of an earlier reply
        (S.RELEASING_INVENTORY, "payment.charged"),  # late reply after a timeout
        (S.CONFIRMED, "shipping.scheduled"),
        (S.CANCELLED, "inventory.released"),
        (S.RESERVING_INVENTORY, "payment.charged"),  # out of order
    ],
)
def test_stale_or_unexpected_replies_are_ignored(state: SagaState, reply: str) -> None:
    assert saga.on_reply(data(state), reply, {"total_cents": 1}) is None


@pytest.mark.parametrize(
    ("state", "next_state", "command"),
    [
        (S.RESERVING_INVENTORY, S.RELEASING_INVENTORY, "inventory.release"),
        (S.CHARGING_PAYMENT, S.REFUNDING_PAYMENT, "payment.refund"),
        (S.SCHEDULING_SHIPMENT, S.CANCELLING_SHIPMENT, "shipping.cancel"),
    ],
)
def test_forward_timeouts_start_compensating(
    state: SagaState, next_state: SagaState, command: str
) -> None:
    step = saga.on_timeout(data(state), max_compensation_attempts=3)
    assert step and step.state is next_state
    assert types(step.commands) == [command]
    assert step.failure_reason and "did not answer in time" in step.failure_reason


def test_compensation_timeouts_resend_then_escalate() -> None:
    d = data(S.REFUNDING_PAYMENT, compensation_attempts=0)
    step = saga.on_timeout(d, max_compensation_attempts=3)
    assert step and step.state is S.REFUNDING_PAYMENT
    assert types(step.commands) == ["payment.refund"]
    assert step.updates["compensation_attempts"] == 1

    step = saga.on_timeout(replace(d, compensation_attempts=2), max_compensation_attempts=3)
    assert step and step.state is S.REQUIRES_ATTENTION
    assert step.order_status is OrderStatus.REQUIRES_ATTENTION
    assert types(step.events) == ["order.requires_attention"]


@pytest.mark.parametrize("state", sorted(saga.TERMINAL))
def test_terminal_states_do_not_time_out(state: SagaState) -> None:
    assert saga.on_timeout(data(state), 3) is None


def test_compensation_retries_back_off_and_remember_where_they_stopped() -> None:
    d = data(S.REFUNDING_PAYMENT)
    waits = []
    for attempts in range(3):
        step = saga.on_timeout(replace(d, compensation_attempts=attempts), 4, (30, 120))
        assert step and step.state is S.REFUNDING_PAYMENT
        waits.append(step.wait_seconds)
    assert waits == [30, 120, 120]  # the last value repeats
    stuck = saga.on_timeout(replace(d, compensation_attempts=3), 4, (30, 120))
    assert stuck and stuck.state is S.REQUIRES_ATTENTION
    assert stuck.updates["stuck_in"] == "REFUNDING_PAYMENT"
    assert stuck.events[0][1]["stuck_in"] == "REFUNDING_PAYMENT"


def test_late_reply_resumes_a_saga_that_asked_for_a_person() -> None:
    d = data(S.REQUIRES_ATTENTION, stuck_in=S.REFUNDING_PAYMENT)
    step = saga.on_reply(d, "payment.refunded", {})
    assert step and step.state is S.RELEASING_INVENTORY
    assert types(step.commands) == ["inventory.release"]
    # Replies the stuck step was not waiting for are still ignored.
    assert saga.on_reply(d, "inventory.released", {}) is None
    assert saga.on_reply(data(S.REQUIRES_ATTENTION), "payment.refunded", {}) is None


def test_operator_resume_resends_the_stuck_compensation() -> None:
    step = saga.resume(data(S.REQUIRES_ATTENTION, stuck_in=S.CANCELLING_SHIPMENT))
    assert step and step.state is S.CANCELLING_SHIPMENT
    assert types(step.commands) == ["shipping.cancel"]
    assert step.updates == {"compensation_attempts": 0}
    assert saga.resume(data(S.CONFIRMED)) is None


@pytest.mark.parametrize(
    ("state", "first"),
    [
        (S.RESERVING_INVENTORY, S.RELEASING_INVENTORY),
        (S.CHARGING_PAYMENT, S.REFUNDING_PAYMENT),
        (S.SCHEDULING_SHIPMENT, S.CANCELLING_SHIPMENT),
        (S.CONFIRMED, S.CANCELLING_SHIPMENT),
    ],
)
def test_cancel_undoes_whatever_was_done(state: SagaState, first: SagaState) -> None:
    step = saga.cancel(data(state), "changed my mind")
    assert step and step.state is first
    assert step.failure_reason == "changed my mind"


@pytest.mark.parametrize(
    "state", [S.CANCELLED, S.REFUNDING_PAYMENT, S.RELEASING_INVENTORY, S.REQUIRES_ATTENTION]
)
def test_cancel_is_refused_once_undoing_has_started(state: SagaState) -> None:
    assert saga.cancel(data(state)) is None
