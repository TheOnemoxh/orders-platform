"""Applies saga steps to the database, atomically with the messages they emit.

Every transition happens in one transaction that (1) locks the saga row, (2) updates the
order and saga, (3) stages outgoing commands/events in the outbox and (4) appends to the
saga log. Either all of it happens or none of it does.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import selectinload

from opkit.envelope import Envelope, command, event
from opkit.logging import get_logger
from opkit.outbox import add_to_outbox, after_commit
from order_service import saga
from order_service.metrics import SAGA_DURATION, SAGA_TIMEOUTS, SAGAS_FINISHED
from order_service.models import Order, Saga, SagaLog

SOURCE = "order-service"

log = get_logger(__name__)


def to_data(order: Order, row: Saga) -> saga.SagaData:
    return saga.SagaData(
        order_id=order.id,
        customer_id=order.customer_id,
        items=[{"sku": i.sku, "quantity": i.quantity} for i in order.items],
        shipping_address=order.shipping_address,
        currency=order.currency,
        state=saga.SagaState(row.state),
        amount_cents=order.total_cents,
        compensation_attempts=row.compensation_attempts,
        failure_reason=order.failure_reason,
        stuck_in=saga.SagaState(row.stuck_in) if row.stuck_in else None,
    )


async def load_for_update(session: AsyncSession, order_id: UUID) -> tuple[Order, Saga] | None:
    row = await session.scalar(
        select(Saga).where(Saga.order_id == order_id).with_for_update(of=Saga)
    )
    if row is None:
        return None
    order = await session.scalar(
        select(Order).where(Order.id == order_id).options(selectinload(Order.items))
    )
    if order is None:  # pragma: no cover - FK makes this impossible
        return None
    return order, row


def record(
    session: AsyncSession,
    order_id: UUID,
    kind: str,
    name: str,
    state: str,
    detail: dict[str, Any] | None = None,
) -> None:
    session.add(SagaLog(order_id=order_id, kind=kind, name=name, state=state, detail=detail or {}))


async def apply(
    session: AsyncSession,
    order: Order,
    row: Saga,
    step: saga.Step,
    *,
    step_timeout: timedelta,
    cause: Envelope | None = None,
) -> None:
    previous = row.state
    now = datetime.now(UTC)

    row.state = step.state.value
    order.status = step.order_status.value
    if step.failure_reason and not order.failure_reason:
        order.failure_reason = step.failure_reason

    updates = step.updates
    if "amount_cents" in updates:
        order.total_cents = updates["amount_cents"]
    for priced in updates.get("priced_items", []):
        for item in order.items:
            if item.sku == priced.get("sku"):
                item.unit_price_cents = priced.get("unit_price_cents")
    if updates.get("payment_id"):
        row.payment_id = updates["payment_id"]
    if updates.get("shipment_id"):
        row.shipment_id = updates["shipment_id"]
        row.tracking_number = updates.get("tracking_number")
    if "compensation_attempts" in updates:
        row.compensation_attempts = updates["compensation_attempts"]
    row.stuck_in = updates.get("stuck_in")

    terminal = step.state in saga.TERMINAL
    wait = timedelta(seconds=step.wait_seconds) if step.wait_seconds else step_timeout
    row.deadline_at = None if terminal else now + wait
    if not terminal:
        row.finished_at = None  # resumed by an operator, or a confirmed order being cancelled

    if previous != step.state.value:
        record(session, order.id, "state", f"{previous} -> {step.state.value}", step.state.value)

    for type_, payload in step.commands:
        envelope = command(type_, order.id, SOURCE, payload)
        if cause is not None:
            envelope = envelope.model_copy(update={"causation_id": cause.message_id})
        await add_to_outbox(session, envelope)
        record(session, order.id, "command", type_, step.state.value, payload)

    for type_, payload in step.events:
        envelope = event(type_, order.id, SOURCE, payload)
        await add_to_outbox(session, envelope)
        record(session, order.id, "event", type_, step.state.value, payload)

    if terminal and row.finished_at is None:
        row.finished_at = now
        outcome = step.state.value.lower()
        seconds = (now - (order.created_at or now)).total_seconds()

        def count() -> None:  # only once the transaction really committed
            SAGAS_FINISHED.labels(outcome).inc()
            SAGA_DURATION.labels(outcome).observe(seconds)

        after_commit(session, count)
        log.info("saga_finished", order_id=str(order.id), outcome=outcome)


async def handle_reply(
    session: AsyncSession, envelope: Envelope, *, step_timeout: timedelta
) -> None:
    loaded = await load_for_update(session, envelope.correlation_id)
    if loaded is None:
        log.warning("reply_for_unknown_order")
        return
    order, row = loaded
    step = saga.on_reply(to_data(order, row), envelope.type, envelope.payload)
    if step is None:
        record(
            session,
            order.id,
            "ignored",
            envelope.type,
            row.state,
            {"reason": "stale or unexpected reply", **envelope.payload},
        )
        log.info("stale_reply_ignored", state=row.state)
        return
    record(session, order.id, "reply", envelope.type, row.state, envelope.payload)
    await apply(session, order, row, step, step_timeout=step_timeout, cause=envelope)


async def operator_step(
    session: AsyncSession,
    order_id: UUID,
    action: str,
    *,
    step_timeout: timedelta,
    reason: str | None = None,
) -> tuple[Order, Saga] | None:
    """Apply a manual action (``resume`` or ``cancel``) to one saga, in the caller's transaction.

    Returns ``None`` if the order does not exist; raises :class:`InvalidTransitionError` if
    the saga's state does not allow the action.
    """
    loaded = await load_for_update(session, order_id)
    if loaded is None:
        return None
    order, row = loaded
    data = to_data(order, row)
    step = saga.resume(data) if action == "resume" else saga.cancel(data, reason or "cancelled")
    if step is None:
        raise InvalidTransitionError(f"cannot {action} an order whose saga is {row.state}")
    record(session, order.id, "manual", action, row.state, {"reason": reason} if reason else {})
    await apply(session, order, row, step, step_timeout=step_timeout)
    return order, row


class InvalidTransitionError(Exception):
    pass


async def sweep_timeouts(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    step_timeout: timedelta,
    max_compensation_attempts: int,
    retry_backoff: tuple[float, ...] = (),
    batch: int = 50,
) -> int:
    """Fire the timeout transition for every saga past its deadline. Safe on N replicas."""
    handled = 0
    async with sessionmaker() as session, session.begin():
        rows = (
            await session.scalars(
                select(Saga)
                .where(Saga.deadline_at < datetime.now(UTC))
                .order_by(Saga.deadline_at)
                .limit(batch)
                .with_for_update(skip_locked=True)
            )
        ).all()
        for row in rows:
            order = await session.scalar(
                select(Order).where(Order.id == row.order_id).options(selectinload(Order.items))
            )
            if order is None:  # pragma: no cover
                continue
            step = saga.on_timeout(to_data(order, row), max_compensation_attempts, retry_backoff)
            if step is None:  # pragma: no cover - terminal sagas have no deadline
                row.deadline_at = None
                continue
            after_commit(session, SAGA_TIMEOUTS.labels(row.state).inc)
            record(session, order.id, "timeout", f"{row.state} timed out", row.state)
            await apply(session, order, row, step, step_timeout=step_timeout)
            handled += 1
    return handled


async def run_sweeper(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    step_timeout: timedelta,
    max_compensation_attempts: int,
    retry_backoff: tuple[float, ...] = (),
    interval: float,
) -> None:
    while True:
        try:
            await sweep_timeouts(
                sessionmaker,
                step_timeout=step_timeout,
                max_compensation_attempts=max_compensation_attempts,
                retry_backoff=retry_backoff,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("sweeper_error")
        await asyncio.sleep(interval)


async def purge_finished(
    sessionmaker: async_sessionmaker[AsyncSession], older_than: timedelta, batch: int = 500
) -> int:
    """Delete finished orders older than ``older_than`` (items, saga and log cascade)."""
    cutoff = datetime.now(UTC) - older_than
    deleted = 0
    while True:
        async with sessionmaker() as session, session.begin():
            ids = select(Saga.order_id).where(Saga.finished_at < cutoff).limit(batch)
            result = await session.execute(delete(Order).where(Order.id.in_(ids)))
        count = int(result.rowcount or 0)  # type: ignore[attr-defined]
        deleted += count
        if count < batch:
            return deleted


async def run_retention(
    sessionmaker: async_sessionmaker[AsyncSession], older_than: timedelta, interval: float = 3600
) -> None:
    while True:
        try:
            if deleted := await purge_finished(sessionmaker, older_than):
                log.info("old_orders_purged", count=deleted)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("retention_error")
        await asyncio.sleep(interval)
