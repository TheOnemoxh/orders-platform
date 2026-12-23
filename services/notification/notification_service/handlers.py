"""Turns order outcomes into customer emails (simulated: stored, not sent)."""

from __future__ import annotations

from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from notification_service.models import notifications
from opkit.envelope import Envelope
from opkit.logging import get_logger

log = get_logger(__name__)


def money(cents: int | None, currency: str | None) -> str:
    if cents is None:
        return "-"
    return f"{currency or 'USD'} {cents / 100:,.2f}"


class UnknownEventError(ValueError):
    pass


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
        case "order.requires_attention":
            return (
                "ops",
                "order_requires_attention",
                f"[ops] Order {short} needs a human",
                f"Compensation stuck in {p.get('stuck_in')} after every retry. Bring that "
                "service back: its late answer resumes the saga by itself. Otherwise call "
                f"POST /admin/orders/{envelope.correlation_id}/resume (see docs/runbook.md).",
            )
    raise UnknownEventError(f"no template for {envelope.type}")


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
