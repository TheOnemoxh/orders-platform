"""Inventory participant: reserve, release and commit stock for an order.

Every handler is idempotent per ``order_id`` (not only per message id): the orchestrator
may re-send a compensation with a new message id, and the answer must be the same.
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from prometheus_client import Counter
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from inventory_service.models import Status, products, reservations
from opkit.envelope import Envelope, Kind
from opkit.logging import get_logger
from opkit.outbox import add_to_outbox

SOURCE = "inventory-service"
OCC_CONFLICTS = Counter(
    "inventory_occ_conflicts_total", "Optimistic-locking conflicts while reserving stock."
)

log = get_logger(__name__)


class OutOfStockError(Exception):
    pass


class ConcurrencyConflictError(Exception):
    """Too many concurrent writers on one product; the message will be retried later."""


async def _reply(
    session: AsyncSession, cause: Envelope, type_: str, payload: dict[str, Any]
) -> None:
    await add_to_outbox(session, cause.reply(Kind.EVENT, type_, SOURCE, payload))


async def _lock_reservation(session: AsyncSession, order_id: UUID) -> Any:
    return (
        await session.execute(
            select(reservations).where(reservations.c.order_id == order_id).with_for_update()
        )
    ).first()


async def _reserve_items(
    session: AsyncSession, items: list[dict[str, Any]], max_retries: int
) -> list[dict[str, Any]]:
    """Reserve every item with optimistic locking. Raises on missing stock."""
    priced: list[dict[str, Any]] = []
    # A stable order (by sku) means two orders never wait on each other's rows in a cycle.
    for item in sorted(items, key=lambda i: str(i["sku"])):
        sku, quantity = str(item["sku"]), int(item["quantity"])
        for _ in range(max_retries):
            product = (await session.execute(select(products).where(products.c.sku == sku))).first()
            if product is None:
                raise OutOfStockError(f"unknown sku {sku}")
            available = product.stock_on_hand - product.reserved
            if available < quantity:
                raise OutOfStockError(
                    f"insufficient stock for {sku}: requested {quantity}, available {available}"
                )
            # Compare-and-swap on the version read above. If someone else changed the row
            # since, zero rows match and we re-read and try again.
            result = await session.execute(
                update(products)
                .where(products.c.sku == sku, products.c.version == product.version)
                .values(
                    reserved=products.c.reserved + quantity,
                    version=products.c.version + 1,
                    updated_at=func.now(),
                )
            )
            if result.rowcount == 1:  # type: ignore[attr-defined]
                break
            OCC_CONFLICTS.inc()
        else:
            raise ConcurrencyConflictError(sku)
        priced.append(
            {
                "sku": sku,
                "name": product.name,
                "quantity": quantity,
                "unit_price_cents": product.price_cents,
            }
        )
    return priced


async def reserve(session: AsyncSession, envelope: Envelope, *, max_retries: int = 10) -> None:
    order_id = UUID(envelope.payload["order_id"])
    items: list[dict[str, Any]] = envelope.payload["items"]

    existing = await _lock_reservation(session, order_id)
    if existing is not None:
        if existing.status in (Status.RESERVED, Status.COMMITTED):
            await _reply(
                session,
                envelope,
                "inventory.reserved",
                {
                    "order_id": str(order_id),
                    "total_cents": existing.total_cents,
                    "items": existing.items,
                },
            )
        else:
            reason = existing.reason or "reservation was already released"
            await _reply(
                session,
                envelope,
                "inventory.rejected",
                {"order_id": str(order_id), "reason": reason},
            )
        return

    try:
        async with session.begin_nested():  # undo partial reservations on failure
            priced = await _reserve_items(session, items, max_retries)
    except OutOfStockError as exc:
        await session.execute(
            reservations.insert().values(
                order_id=order_id, status=Status.REJECTED, items=items, reason=str(exc)
            )
        )
        await _reply(
            session, envelope, "inventory.rejected", {"order_id": str(order_id), "reason": str(exc)}
        )
        return

    total = sum(i["unit_price_cents"] * i["quantity"] for i in priced)
    await session.execute(
        reservations.insert().values(
            order_id=order_id, status=Status.RESERVED, items=priced, total_cents=total
        )
    )
    await _reply(
        session,
        envelope,
        "inventory.reserved",
        {"order_id": str(order_id), "total_cents": total, "items": priced},
    )


async def _adjust(session: AsyncSession, items: list[dict[str, Any]], *, commit: bool) -> None:
    for item in sorted(items, key=lambda i: str(i["sku"])):
        quantity = int(item["quantity"])
        values: dict[str, Any] = {
            "reserved": products.c.reserved - quantity,
            "version": products.c.version + 1,
            "updated_at": func.now(),
        }
        if commit:
            values["stock_on_hand"] = products.c.stock_on_hand - quantity
        await session.execute(update(products).where(products.c.sku == item["sku"]).values(values))


async def release(session: AsyncSession, envelope: Envelope) -> None:
    order_id = UUID(envelope.payload["order_id"])
    existing = await _lock_reservation(session, order_id)
    if existing is None:
        # Compensation arrived before (or instead of) the reservation: leave a tombstone.
        await session.execute(
            reservations.insert().values(
                order_id=order_id,
                status=Status.RELEASED,
                items=[],
                reason="released before it was reserved",
            )
        )
    elif existing.status == Status.RESERVED:
        await _adjust(session, existing.items, commit=False)
        await session.execute(
            update(reservations)
            .where(reservations.c.order_id == order_id)
            .values(status=Status.RELEASED, updated_at=func.now())
        )
    elif existing.status == Status.COMMITTED:
        # A confirmed order that is being cancelled: the units come back to the shelf.
        for item in sorted(existing.items, key=lambda i: str(i["sku"])):
            await session.execute(
                update(products)
                .where(products.c.sku == item["sku"])
                .values(
                    stock_on_hand=products.c.stock_on_hand + int(item["quantity"]),
                    version=products.c.version + 1,
                    updated_at=func.now(),
                )
            )
        await session.execute(
            update(reservations)
            .where(reservations.c.order_id == order_id)
            .values(status=Status.RELEASED, reason="returned to stock", updated_at=func.now())
        )
    await _reply(session, envelope, "inventory.released", {"order_id": str(order_id)})


async def commit(session: AsyncSession, envelope: Envelope) -> None:
    """``order.confirmed``: reserved units leave the warehouse for good."""
    order_id = UUID(envelope.payload["order_id"])
    existing = await _lock_reservation(session, order_id)
    if existing is None or existing.status != Status.RESERVED:
        return
    await _adjust(session, existing.items, commit=True)
    await session.execute(
        update(reservations)
        .where(reservations.c.order_id == order_id)
        .values(status=Status.COMMITTED, updated_at=func.now())
    )
