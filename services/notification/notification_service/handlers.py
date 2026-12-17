"""Turns order outcomes into customer emails (simulated: stored, not sent)."""

from __future__ import annotations

from typing import Any

from sqlalchemy import Column, DateTime, MetaData, Table, Text, Uuid, func
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.types import BigInteger

from opkit.envelope import Envelope
from opkit.logging import get_logger

metadata = MetaData()
notifications = Table(
    "notifications",
    metadata,
    Column("id", BigInteger, primary_key=True),
    Column("order_id", Uuid, nullable=False),
    Column("customer_id", Text),
    Column("channel", Text, nullable=False),
    Column("template", Text, nullable=False),
    Column("subject", Text, nullable=False),
    Column("body", Text, nullable=False),
    Column("created_at", DateTime(timezone=True), server_default=func.now()),
)

log = get_logger(__name__)


def money(cents: int | None, currency: str | None) -> str:
    if cents is None:
        return "-"
    return f"{currency or 'USD'} {cents / 100:,.2f}"


def render(envelope: Envelope) -> tuple[str, str, str, str]:
    """Return (channel, template, subject, body) for an order event."""
    p: dict[str, Any] = envelope.payload
    short = str(envelope.correlation_id)[:8]
    match envelope.type:
        case "order.confirmed":
            return (
                "email",
                "order_confirmed",
                f"Your order {short} is confirmed",
                f"We charged {money(p.get('amount_cents'), p.get('currency'))}. "
                f"Tracking number: {p.get('tracking_number')}.",
            )
        case "order.cancelled":
            return (
                "email",
                "order_cancelled",
                f"Your order {short} was cancelled",
                f"Reason: {p.get('reason') or 'unknown'}. Any charge has been refunded.",
            )
        case _:
            return (
                "ops",
                "order_requires_attention",
                f"[ops] Order {short} needs a human",
                f"Compensation stuck in {p.get('stuck_in')}. Check the DLQ and replay it.",
            )


async def notify(session: AsyncSession, envelope: Envelope) -> None:
    channel, template, subject, body = render(envelope)
    result = await session.execute(
        insert(notifications)
        .values(
            order_id=envelope.correlation_id,
            customer_id=envelope.payload.get("customer_id"),
            channel=channel,
            template=template,
            subject=subject,
            body=body,
        )
        .on_conflict_do_nothing(constraint="notifications_once")
    )
    if result.rowcount:  # type: ignore[attr-defined]
        log.info("notification_sent", channel=channel, template=template, subject=subject)
