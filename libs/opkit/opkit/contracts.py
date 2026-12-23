"""Typed message contracts: one Pydantic model per message type on the bus.

Producers build payloads as plain dicts (they stay readable in the saga), and every
consumer validates an incoming payload against its contract *before* the handler runs.
A payload that does not match can never succeed, so it is dead-lettered straight away
(:class:`NonRetryableError`) instead of burning through the retry queues.

Commands also carry an invariant on who may send them: only the order orchestrator asks
participants to do work, so a ``cmd.*`` from anyone else is rejected the same way.

``docs/asyncapi.json`` is generated from this module (``python scripts/asyncapi.py``) and
a test fails if the two drift apart.
"""

from __future__ import annotations

from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from opkit.envelope import Envelope, Kind

ORCHESTRATOR = "order-service"
Currency = Literal["USD"]


class NonRetryableError(Exception):
    """The message can never be handled: send it to the dead-letter queue right away."""


class Contract(BaseModel):
    # New optional fields can be added without breaking older consumers.
    model_config = ConfigDict(extra="ignore", frozen=True)

    order_id: UUID


class Item(BaseModel):
    sku: str = Field(min_length=1, max_length=32)
    quantity: int = Field(ge=1, le=100)


class PricedItem(Item):
    name: str
    unit_price_cents: int = Field(ge=0)


class Address(BaseModel):
    model_config = ConfigDict(extra="allow")

    line1: str = Field(min_length=1)
    city: str = Field(min_length=1)
    country: str = Field(pattern=r"^[A-Z]{2}$")


class Failure(Contract):
    reason: str


# --- commands (order-service -> participant) -------------------------------------------


class ReserveInventory(Contract):
    items: list[Item] = Field(min_length=1)


class ReleaseInventory(Contract):
    pass


class ChargePayment(Contract):
    customer_id: str = Field(min_length=1)
    amount_cents: int = Field(gt=0)
    currency: Currency


class RefundPayment(Contract):
    pass


class ScheduleShipment(Contract):
    address: Address
    items: list[Item] = Field(min_length=1)


class CancelShipment(Contract):
    pass


# --- replies (participant -> order-service) --------------------------------------------


class InventoryReserved(Contract):
    total_cents: int = Field(ge=0)
    items: list[PricedItem]


class InventoryReleased(Contract):
    pass


class PaymentCharged(Contract):
    payment_id: str


class PaymentRefunded(Contract):
    pass


class ShipmentScheduled(Contract):
    shipment_id: str
    tracking_number: str
    carrier: str
    eta: str | None = None


class ShipmentCancelled(Contract):
    pass


# --- order outcomes (order-service -> anyone) ------------------------------------------


class OrderConfirmed(Contract):
    customer_id: str
    amount_cents: int | None
    currency: Currency
    tracking_number: str | None


class OrderCancelled(Contract):
    customer_id: str
    reason: str | None


class OrderRequiresAttention(Contract):
    customer_id: str | None = None
    stuck_in: str


COMMANDS: dict[str, type[Contract]] = {
    "inventory.reserve": ReserveInventory,
    "inventory.release": ReleaseInventory,
    "payment.charge": ChargePayment,
    "payment.refund": RefundPayment,
    "shipping.schedule": ScheduleShipment,
    "shipping.cancel": CancelShipment,
}

EVENTS: dict[str, type[Contract]] = {
    "inventory.reserved": InventoryReserved,
    "inventory.rejected": Failure,
    "inventory.released": InventoryReleased,
    "payment.charged": PaymentCharged,
    "payment.declined": Failure,
    "payment.refunded": PaymentRefunded,
    "shipping.scheduled": ShipmentScheduled,
    "shipping.failed": Failure,
    "shipping.cancelled": ShipmentCancelled,
    "order.confirmed": OrderConfirmed,
    "order.cancelled": OrderCancelled,
    "order.requires_attention": OrderRequiresAttention,
}


def contract_for(kind: Kind, type_: str) -> type[Contract] | None:
    return (COMMANDS if kind is Kind.COMMAND else EVENTS).get(type_)


def validate(envelope: Envelope) -> Contract | None:
    """Check an incoming message. Raises :class:`NonRetryableError` if it is unusable.

    Returns the parsed payload, or ``None`` for a type with no registered contract.
    """
    if envelope.kind is Kind.COMMAND and envelope.source != ORCHESTRATOR:
        raise NonRetryableError(f"{envelope.type} may only be sent by {ORCHESTRATOR}")
    model = contract_for(envelope.kind, envelope.type)
    if model is None:
        return None
    try:
        return model.model_validate(envelope.payload)
    except ValidationError as exc:
        raise NonRetryableError(f"{envelope.type} payload breaks its contract: {exc}") from exc


def json_schemas() -> dict[str, dict[str, Any]]:
    """JSON Schema of every payload, keyed by routing key (``cmd.x.y`` / ``evt.x.y``)."""
    schemas: dict[str, dict[str, Any]] = {}
    for prefix, registry in (("cmd", COMMANDS), ("evt", EVENTS)):
        for type_, model in sorted(registry.items()):
            schemas[f"{prefix}.{type_}"] = model.model_json_schema()
    return schemas
