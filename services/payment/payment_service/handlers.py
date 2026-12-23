"""Payment participant backed by a simulated card processor (no real money, no Stripe).

The processor's behaviour is deterministic so every saga path can be demoed on demand:

* a customer id containing ``+decline`` is declined by the "issuer";
* amounts above ``max_charge_cents`` are declined for exceeding the card limit;
* the ``chaos`` table injects latency, random transient failures (which exercise the
  retry queues and the DLQ) or declines everything.
"""

from __future__ import annotations

import asyncio
import secrets
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from opkit.envelope import Envelope, Kind
from opkit.logging import get_logger
from opkit.outbox import add_to_outbox
from opkit.service import ServiceRuntime
from payment_service.models import Status, chaos, payments

SOURCE = "payment-service"

log = get_logger(__name__)


class ProviderUnavailableError(Exception):
    """A transient processor failure: the broker will retry the message with backoff."""


async def _reply(
    session: AsyncSession, cause: Envelope, type_: str, payload: dict[str, Any]
) -> None:
    await add_to_outbox(session, cause.reply(Kind.EVENT, type_, SOURCE, payload))


async def _lock_payment(session: AsyncSession, order_id: UUID) -> Any:
    return (
        await session.execute(
            select(payments).where(payments.c.order_id == order_id).with_for_update()
        )
    ).first()


def decline_reason(customer_id: str, amount_cents: int, max_charge_cents: int) -> str | None:
    if "+decline" in customer_id:
        return "card declined by issuer"
    if amount_cents > max_charge_cents:
        return f"amount exceeds card limit ({max_charge_cents / 100:.2f})"
    return None


async def charge(session: AsyncSession, envelope: Envelope, *, max_charge_cents: int) -> None:
    p = envelope.payload
    order_id = UUID(p["order_id"])
    settings = (await session.execute(select(chaos))).one()

    existing = await _lock_payment(session, order_id)
    if existing is not None:
        if existing.status == Status.CHARGED:
            await _reply(
                session,
                envelope,
                "payment.charged",
                {"order_id": str(order_id), "payment_id": existing.payment_id},
            )
        else:
            reason = existing.reason or f"payment is {existing.status.lower()}"
            await _reply(
                session, envelope, "payment.declined", {"order_id": str(order_id), "reason": reason}
            )
        return

    if settings.failure_rate and secrets.SystemRandom().random() < settings.failure_rate:
        raise ProviderUnavailableError("simulated processor outage")

    reason = (
        "issuer unavailable"
        if settings.decline_all
        else decline_reason(p["customer_id"], int(p["amount_cents"]), max_charge_cents)
    )
    payment_id = f"pay_{secrets.token_hex(8)}"
    await session.execute(
        payments.insert().values(
            order_id=order_id,
            payment_id=payment_id,
            customer_id=p["customer_id"],
            amount_cents=p["amount_cents"],
            currency=p["currency"],
            status=Status.DECLINED if reason else Status.CHARGED,
            reason=reason,
        )
    )
    if reason:
        await _reply(
            session, envelope, "payment.declined", {"order_id": str(order_id), "reason": reason}
        )
    else:
        await _reply(
            session,
            envelope,
            "payment.charged",
            {"order_id": str(order_id), "payment_id": payment_id},
        )


async def refund(session: AsyncSession, envelope: Envelope) -> None:
    order_id = UUID(envelope.payload["order_id"])
    existing = await _lock_payment(session, order_id)
    if existing is None:
        await session.execute(
            payments.insert().values(
                order_id=order_id,
                payment_id=f"void_{secrets.token_hex(8)}",
                status=Status.VOIDED,
                reason="voided before it was charged",
            )
        )
    elif existing.status == Status.CHARGED:
        await session.execute(
            update(payments)
            .where(payments.c.order_id == order_id)
            .values(status=Status.REFUNDED, updated_at=func.now())
        )
    await _reply(session, envelope, "payment.refunded", {"order_id": str(order_id)})


async def simulate_latency(runtime: ServiceRuntime, envelope: Envelope) -> None:
    """Chaos latency, applied before the handler's transaction opens (see Subscription)."""
    if envelope.type != "payment.charge":
        return
    async with runtime.sessionmaker() as session:
        latency_ms = await session.scalar(select(chaos.c.latency_ms))
    if latency_ms:
        await asyncio.sleep(latency_ms / 1000)
