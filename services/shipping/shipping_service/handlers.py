"""Shipping participant with simulated carriers."""

from __future__ import annotations

import asyncio
import secrets
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from opkit.envelope import Envelope, Kind
from opkit.outbox import add_to_outbox
from opkit.service import ServiceRuntime
from shipping_service.models import Status, chaos, shipments

SOURCE = "shipping-service"
CARRIERS: dict[str, tuple[str, int]] = {"CO": ("Coordinadora", 2), "US": ("UPS", 3)}
DEFAULT_CARRIER = ("DHL Express", 7)


async def _reply(
    session: AsyncSession, cause: Envelope, type_: str, payload: dict[str, Any]
) -> None:
    await add_to_outbox(session, cause.reply(Kind.EVENT, type_, SOURCE, payload))


async def _lock(session: AsyncSession, order_id: UUID) -> Any:
    return (
        await session.execute(
            select(shipments).where(shipments.c.order_id == order_id).with_for_update()
        )
    ).first()


def plan(country: str, today: date) -> tuple[str, date]:
    carrier, days = CARRIERS.get(country, DEFAULT_CARRIER)
    return carrier, today + timedelta(days=days)


async def schedule(
    session: AsyncSession, envelope: Envelope, *, unsupported: frozenset[str]
) -> None:
    order_id = UUID(envelope.payload["order_id"])
    address: dict[str, Any] = envelope.payload["address"]
    settings = (await session.execute(select(chaos))).one()

    existing = await _lock(session, order_id)
    if existing is not None:
        if existing.status == Status.SCHEDULED:
            await _reply(
                session,
                envelope,
                "shipping.scheduled",
                {
                    "order_id": str(order_id),
                    "shipment_id": existing.shipment_id,
                    "tracking_number": existing.tracking_number,
                    "carrier": existing.carrier,
                    "eta": existing.eta.isoformat() if existing.eta else None,
                },
            )
        else:
            await _reply(
                session,
                envelope,
                "shipping.failed",
                {"order_id": str(order_id), "reason": existing.reason or "shipment cancelled"},
            )
        return

    country = str(address.get("country", "")).upper()
    reason = None
    if settings.fail_all:
        reason = "carrier network unavailable"
    elif country in unsupported:
        reason = f"no carrier delivers to {country}"

    shipment_id = f"shp_{secrets.token_hex(8)}"
    if reason:
        await session.execute(
            shipments.insert().values(
                order_id=order_id,
                shipment_id=shipment_id,
                status=Status.FAILED,
                address=address,
                reason=reason,
            )
        )
        await _reply(
            session, envelope, "shipping.failed", {"order_id": str(order_id), "reason": reason}
        )
        return

    carrier, eta = plan(country, datetime.now(UTC).date())
    tracking = f"{carrier[:3].upper()}{secrets.randbelow(10**10):010d}"
    await session.execute(
        shipments.insert().values(
            order_id=order_id,
            shipment_id=shipment_id,
            status=Status.SCHEDULED,
            carrier=carrier,
            tracking_number=tracking,
            eta=eta,
            address=address,
        )
    )
    await _reply(
        session,
        envelope,
        "shipping.scheduled",
        {
            "order_id": str(order_id),
            "shipment_id": shipment_id,
            "tracking_number": tracking,
            "carrier": carrier,
            "eta": eta.isoformat(),
        },
    )


async def cancel(session: AsyncSession, envelope: Envelope) -> None:
    order_id = UUID(envelope.payload["order_id"])
    existing = await _lock(session, order_id)
    if existing is None:
        await session.execute(
            shipments.insert().values(
                order_id=order_id,
                shipment_id=f"shp_{secrets.token_hex(8)}",
                status=Status.CANCELLED,
                reason="cancelled before it was scheduled",
            )
        )
    elif existing.status == Status.SCHEDULED:
        await session.execute(
            update(shipments)
            .where(shipments.c.order_id == order_id)
            .values(
                status=Status.CANCELLED, reason="cancelled by order saga", updated_at=func.now()
            )
        )
    await _reply(session, envelope, "shipping.cancelled", {"order_id": str(order_id)})


async def simulate_latency(runtime: ServiceRuntime, envelope: Envelope) -> None:
    """Chaos latency, applied before the handler's transaction opens (see Subscription)."""
    if envelope.type != "shipping.schedule":
        return
    async with runtime.sessionmaker() as session:
        latency_ms = await session.scalar(select(chaos.c.latency_ms))
    if latency_ms:
        await asyncio.sleep(latency_ms / 1000)
