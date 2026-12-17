from uuid import uuid4

import pytest
from pydantic import ValidationError

from opkit.envelope import Envelope, Kind, command, event


def test_routing_key_is_kind_plus_type() -> None:
    cmd = command("payment.charge", uuid4(), "order-service", {"amount_cents": 100})
    evt = event("payment.charged", uuid4(), "payment-service", {})
    assert cmd.routing_key == "cmd.payment.charge"
    assert evt.routing_key == "evt.payment.charged"


def test_reply_keeps_correlation_and_sets_causation() -> None:
    cmd = command("inventory.reserve", uuid4(), "order-service", {})
    reply = cmd.reply(Kind.EVENT, "inventory.reserved", "inventory-service", {"total_cents": 1})
    assert reply.correlation_id == cmd.correlation_id
    assert reply.causation_id == cmd.message_id
    assert reply.message_id != cmd.message_id


def test_round_trips_through_bytes() -> None:
    original = event("order.confirmed", uuid4(), "order-service", {"nested": {"a": [1, 2]}})
    assert Envelope.from_bytes(original.to_bytes()) == original


@pytest.mark.parametrize("bad_type", ["Payment.Charge", "payment", "payment.charge.now", ""])
def test_rejects_malformed_types(bad_type: str) -> None:
    with pytest.raises(ValidationError):
        command(bad_type, uuid4(), "x", {})
