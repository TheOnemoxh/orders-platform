"""The order saga as a pure state machine.

No I/O lives here: given the saga's data and something that happened (a reply from a
participant, or a timeout), these functions return the next :class:`Step` - the new state
plus the commands and events to emit. That makes every path, including the unhappy ones,
trivially unit-testable. :mod:`order_service.orchestrator` applies steps to the database.

Forward path::

    RESERVING_INVENTORY --reserved--> CHARGING_PAYMENT --charged--> SCHEDULING_SHIPMENT
        --scheduled--> CONFIRMED

Compensations run in reverse order of the work that was done::

    CANCELLING_SHIPMENT --> REFUNDING_PAYMENT --> RELEASING_INVENTORY --> CANCELLED

Every participant treats a compensation for work it never did as a *tombstone*: refunding a
payment that was never charged records it as voided, so a charge command that arrives late
(after a timeout) is declined instead of taking the customer's money.

A compensation that keeps timing out is re-sent with growing back-off. After the last
attempt the saga parks in ``REQUIRES_ATTENTION`` and remembers where it stopped
(``stuck_in``). It is not a dead end: the reply the compensation was waiting for still
resumes the chain whenever it arrives, and an operator can :func:`resume` it by hand.

A customer can :func:`cancel` an order at any point: an order in flight compensates the way
a timeout would, and a confirmed order runs the whole compensation chain (cancel the
shipment, refund the card, put the stock back).
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from enum import StrEnum
from typing import Any
from uuid import UUID


class SagaState(StrEnum):
    RESERVING_INVENTORY = "RESERVING_INVENTORY"
    CHARGING_PAYMENT = "CHARGING_PAYMENT"
    SCHEDULING_SHIPMENT = "SCHEDULING_SHIPMENT"
    CONFIRMED = "CONFIRMED"
    CANCELLING_SHIPMENT = "CANCELLING_SHIPMENT"
    REFUNDING_PAYMENT = "REFUNDING_PAYMENT"
    RELEASING_INVENTORY = "RELEASING_INVENTORY"
    CANCELLED = "CANCELLED"
    REQUIRES_ATTENTION = "REQUIRES_ATTENTION"


class OrderStatus(StrEnum):
    PENDING = "PENDING"
    CONFIRMED = "CONFIRMED"
    CANCELLED = "CANCELLED"
    REQUIRES_ATTENTION = "REQUIRES_ATTENTION"


TERMINAL = frozenset({SagaState.CONFIRMED, SagaState.CANCELLED, SagaState.REQUIRES_ATTENTION})
COMPENSATING = frozenset(
    {
        SagaState.CANCELLING_SHIPMENT,
        SagaState.REFUNDING_PAYMENT,
        SagaState.RELEASING_INVENTORY,
    }
)

Message = tuple[str, dict[str, Any]]


@dataclass(frozen=True)
class SagaData:
    order_id: UUID
    customer_id: str
    items: list[dict[str, Any]]
    shipping_address: dict[str, Any]
    currency: str
    state: SagaState
    amount_cents: int | None = None
    compensation_attempts: int = 0
    failure_reason: str | None = None
    stuck_in: SagaState | None = None


@dataclass(frozen=True)
class Step:
    state: SagaState
    commands: tuple[Message, ...] = ()
    events: tuple[Message, ...] = ()
    failure_reason: str | None = None
    updates: dict[str, Any] = field(default_factory=dict)
    wait_seconds: float | None = None
    """How long to wait for the next reply. ``None``: the orchestrator's step timeout."""

    @property
    def order_status(self) -> OrderStatus:
        return order_status_for(self.state)


def order_status_for(state: SagaState) -> OrderStatus:
    if state is SagaState.CONFIRMED:
        return OrderStatus.CONFIRMED
    if state is SagaState.CANCELLED:
        return OrderStatus.CANCELLED
    if state is SagaState.REQUIRES_ATTENTION:
        return OrderStatus.REQUIRES_ATTENTION
    return OrderStatus.PENDING


# --- commands -------------------------------------------------------------------------


def _reserve(d: SagaData) -> Message:
    return "inventory.reserve", {"order_id": str(d.order_id), "items": d.items}


def _charge(d: SagaData, amount_cents: int) -> Message:
    return "payment.charge", {
        "order_id": str(d.order_id),
        "customer_id": d.customer_id,
        "amount_cents": amount_cents,
        "currency": d.currency,
    }


def _schedule(d: SagaData) -> Message:
    return "shipping.schedule", {
        "order_id": str(d.order_id),
        "address": d.shipping_address,
        "items": d.items,
    }


def _cancel_shipment(d: SagaData) -> Message:
    return "shipping.cancel", {"order_id": str(d.order_id)}


def _refund(d: SagaData) -> Message:
    return "payment.refund", {"order_id": str(d.order_id)}


def _release(d: SagaData) -> Message:
    return "inventory.release", {"order_id": str(d.order_id)}


COMPENSATION_COMMAND: dict[SagaState, Callable[[SagaData], Message]] = {
    SagaState.CANCELLING_SHIPMENT: _cancel_shipment,
    SagaState.REFUNDING_PAYMENT: _refund,
    SagaState.RELEASING_INVENTORY: _release,
}


def _cancelled_event(d: SagaData, reason: str | None) -> Message:
    return "order.cancelled", {
        "order_id": str(d.order_id),
        "customer_id": d.customer_id,
        "reason": reason,
    }


def _compensate(d: SagaData, first: SagaState, reason: str) -> Step:
    return Step(
        state=first,
        commands=(COMPENSATION_COMMAND[first](d),),
        failure_reason=reason,
        updates={"compensation_attempts": 0},
    )


# --- transitions ----------------------------------------------------------------------


def start(d: SagaData) -> Step:
    return Step(state=SagaState.RESERVING_INVENTORY, commands=(_reserve(d),))


def on_reply(d: SagaData, reply: str, payload: dict[str, Any]) -> Step | None:
    """Next step for a participant's reply, or ``None`` if the reply is stale/unexpected.

    Stale replies are normal: a participant may answer after the orchestrator already
    timed out and moved on. Ignoring them is safe because compensations are tombstones.
    A saga parked in ``REQUIRES_ATTENTION`` still accepts the reply its stuck compensation
    was waiting for, and carries on from there.
    """
    s = SagaState
    if d.state is s.REQUIRES_ATTENTION:
        if d.stuck_in is None:
            return None
        return on_reply(replace(d, state=d.stuck_in, stuck_in=None), reply, payload)
    match (d.state, reply):
        case (s.RESERVING_INVENTORY, "inventory.reserved"):
            amount = int(payload["total_cents"])
            return Step(
                state=s.CHARGING_PAYMENT,
                commands=(_charge(d, amount),),
                updates={"amount_cents": amount, "priced_items": payload.get("items", [])},
            )
        case (s.RESERVING_INVENTORY, "inventory.rejected"):
            reason = str(payload.get("reason", "inventory rejected the reservation"))
            return Step(
                state=s.CANCELLED,
                events=(_cancelled_event(d, reason),),
                failure_reason=reason,
            )
        case (s.CHARGING_PAYMENT, "payment.charged"):
            return Step(
                state=s.SCHEDULING_SHIPMENT,
                commands=(_schedule(d),),
                updates={"payment_id": payload.get("payment_id")},
            )
        case (s.CHARGING_PAYMENT, "payment.declined"):
            reason = f"payment declined: {payload.get('reason', 'unknown')}"
            return _compensate(d, s.RELEASING_INVENTORY, reason)
        case (s.SCHEDULING_SHIPMENT, "shipping.scheduled"):
            return Step(
                state=s.CONFIRMED,
                events=(
                    (
                        "order.confirmed",
                        {
                            "order_id": str(d.order_id),
                            "customer_id": d.customer_id,
                            "amount_cents": d.amount_cents,
                            "currency": d.currency,
                            "tracking_number": payload.get("tracking_number"),
                        },
                    ),
                ),
                updates={
                    "shipment_id": payload.get("shipment_id"),
                    "tracking_number": payload.get("tracking_number"),
                },
            )
        case (s.SCHEDULING_SHIPMENT, "shipping.failed"):
            reason = f"shipping failed: {payload.get('reason', 'unknown')}"
            return _compensate(d, s.REFUNDING_PAYMENT, reason)
        case (s.CANCELLING_SHIPMENT, "shipping.cancelled"):
            return Step(
                state=s.REFUNDING_PAYMENT,
                commands=(_refund(d),),
                updates={"compensation_attempts": 0},
            )
        case (s.REFUNDING_PAYMENT, "payment.refunded"):
            return Step(
                state=s.RELEASING_INVENTORY,
                commands=(_release(d),),
                updates={"compensation_attempts": 0},
            )
        case (s.RELEASING_INVENTORY, "inventory.released"):
            return Step(state=s.CANCELLED, events=(_cancelled_event(d, d.failure_reason),))
    return None


def on_timeout(
    d: SagaData, max_compensation_attempts: int, retry_backoff: Sequence[float] = ()
) -> Step | None:
    """Next step when a participant did not answer before the deadline.

    A compensation is re-sent up to ``max_compensation_attempts`` times; the n-th re-send
    waits ``retry_backoff[n - 1]`` seconds (the last value repeats; empty means the
    normal step timeout).
    """
    s = SagaState
    match d.state:
        case s.RESERVING_INVENTORY:
            # The reservation may still happen; releasing leaves a tombstone that blocks it.
            return _compensate(d, s.RELEASING_INVENTORY, "inventory did not answer in time")
        case s.CHARGING_PAYMENT:
            return _compensate(d, s.REFUNDING_PAYMENT, "payment did not answer in time")
        case s.SCHEDULING_SHIPMENT:
            return _compensate(d, s.CANCELLING_SHIPMENT, "shipping did not answer in time")
        case state if state in COMPENSATING:
            attempts = d.compensation_attempts + 1
            if attempts >= max_compensation_attempts:
                return Step(
                    state=s.REQUIRES_ATTENTION,
                    events=(
                        (
                            "order.requires_attention",
                            {
                                "order_id": str(d.order_id),
                                "customer_id": d.customer_id,
                                "stuck_in": state.value,
                            },
                        ),
                    ),
                    failure_reason=f"compensation {state.value} did not complete",
                    updates={"stuck_in": state.value},
                )
            # Compensations must eventually succeed: re-send the same idempotent command.
            wait = retry_backoff[min(attempts, len(retry_backoff)) - 1] if retry_backoff else None
            return Step(
                state=state,
                commands=(COMPENSATION_COMMAND[state](d),),
                updates={"compensation_attempts": attempts},
                wait_seconds=wait,
            )
    return None


def resume(d: SagaData) -> Step | None:
    """Operator action: re-send the stuck compensation with a fresh retry budget."""
    if d.state is not SagaState.REQUIRES_ATTENTION or d.stuck_in is None:
        return None
    return Step(
        state=d.stuck_in,
        commands=(COMPENSATION_COMMAND[d.stuck_in](d),),
        updates={"compensation_attempts": 0},
    )


def cancel(d: SagaData, reason: str = "cancelled by the customer") -> Step | None:
    """Customer action: undo the order. ``None`` if it is already being undone or done."""
    s = SagaState
    match d.state:
        case s.RESERVING_INVENTORY:
            return _compensate(d, s.RELEASING_INVENTORY, reason)
        case s.CHARGING_PAYMENT:
            return _compensate(d, s.REFUNDING_PAYMENT, reason)
        case s.SCHEDULING_SHIPMENT | s.CONFIRMED:
            return _compensate(d, s.CANCELLING_SHIPMENT, reason)
    return None
