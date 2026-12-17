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

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import selectinload

from opkit.envelope import Envelope, command, event
from opkit.logging import get_logger
from opkit.outbox import add_to_outbox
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

    terminal = step.state in saga.TERMINAL
    row.deadline_at = None if terminal else now + step_timeout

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
        SAGAS_FINISHED.labels(outcome).inc()
        created = order.created_at or now
        SAGA_DURATION.labels(outcome).observe((now - created).total_seconds())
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


async def sweep_timeouts(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    step_timeout: timedelta,
    max_compensation_attempts: int,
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
            step = saga.on_timeout(to_data(order, row), max_compensation_attempts)
            if step is None:  # pragma: no cover - terminal sagas have no deadline
                row.deadline_at = None
                continue
            SAGA_TIMEOUTS.labels(row.state).inc()
            record(session, order.id, "timeout", f"{row.state} timed out", row.state)
            await apply(session, order, row, step, step_timeout=step_timeout)
            handled += 1
    return handled


async def run_sweeper(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    step_timeout: timedelta,
    max_compensation_attempts: int,
    interval: float,
) -> None:
    while True:
        try:
            await sweep_timeouts(
                sessionmaker,
                step_timeout=step_timeout,
                max_compensation_attempts=max_compensation_attempts,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.error("sweeper_error", error=repr(exc))
        await asyncio.sleep(interval)
