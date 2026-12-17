from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from opkit.service import ServiceRuntime, get_session
from order_service import saga
from order_service.metrics import IDEMPOTENT_REPLAYS, SAGAS_STARTED
from order_service.models import Order, OrderItem, Saga, SagaLog
from order_service.orchestrator import apply, record, to_data
from order_service.schemas import CreateOrder, OrderDetail, OrderItemOut, OrderOut, TimelineEntry
from order_service.settings import Settings

router = APIRouter(tags=["orders"])
Session = Annotated[AsyncSession, Depends(get_session)]


def to_out(order: Order) -> OrderOut:
    s = order.saga
    return OrderOut(
        id=order.id,
        customer_id=order.customer_id,
        status=order.status,
        saga_state=s.state,
        currency=order.currency,
        total_cents=order.total_cents,
        failure_reason=order.failure_reason,
        items=[OrderItemOut.model_validate(i) for i in order.items],
        shipping_address=order.shipping_address,
        payment_id=s.payment_id,
        shipment_id=s.shipment_id,
        tracking_number=s.tracking_number,
        created_at=order.created_at,
        updated_at=order.updated_at,
        finished_at=s.finished_at,
    )


def _timeout(request: Request) -> timedelta:
    runtime: ServiceRuntime = request.app.state.runtime
    settings = runtime.settings
    assert isinstance(settings, Settings)  # noqa: S101 - wiring invariant
    return timedelta(seconds=settings.step_timeout_seconds)


@router.post(
    "/orders",
    status_code=202,
    response_model=OrderOut,
    responses={
        200: {"description": "Replayed: this Idempotency-Key already created an order"},
        422: {"description": "Invalid body, or Idempotency-Key reused with a different body"},
    },
)
async def create_order(
    body: CreateOrder,
    request: Request,
    response: Response,
    session: Session,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key", min_length=8, max_length=200)],
) -> OrderOut:
    """Accept an order and start its saga. The answer comes back before the saga ends.

    Retrying with the same ``Idempotency-Key`` and body returns the original order
    instead of creating a second one, even if the first request is still in flight.
    """
    request_hash = hashlib.sha256(body.model_dump_json().encode()).hexdigest()
    order_id = uuid.uuid4()
    async with session.begin():
        inserted = await session.scalar(
            insert(Order)
            .values(
                id=order_id,
                customer_id=body.customer_id,
                status=saga.OrderStatus.PENDING.value,
                currency=body.currency,
                shipping_address=body.shipping_address.model_dump(),
                idempotency_key=idempotency_key,
                request_hash=request_hash,
            )
            .on_conflict_do_nothing(index_elements=[Order.idempotency_key])
            .returning(Order.id)
        )
        if inserted is None:
            existing = await session.scalar(
                select(Order).where(Order.idempotency_key == idempotency_key)
            )
            assert existing is not None  # noqa: S101 - the conflict proves it exists
            if existing.request_hash != request_hash:
                raise HTTPException(
                    422, "Idempotency-Key was already used with a different request body"
                )
            IDEMPOTENT_REPLAYS.inc()
            response.status_code = 200
            response.headers["Idempotent-Replayed"] = "true"
            response.headers["Location"] = f"/orders/{existing.id}"
            return to_out(existing)

        session.add_all(
            OrderItem(order_id=order_id, sku=i.sku, quantity=i.quantity) for i in body.items
        )
        row = Saga(order_id=order_id, state=saga.SagaState.RESERVING_INVENTORY.value)
        session.add(row)
        await session.flush()
        order = await session.scalar(
            select(Order).where(Order.id == order_id).options(selectinload(Order.items))
        )
        assert order is not None  # noqa: S101
        record(session, order_id, "state", "order accepted", row.state, body.model_dump())
        await apply(
            session, order, row, saga.start(to_data(order, row)), step_timeout=_timeout(request)
        )
        SAGAS_STARTED.inc()
    await session.refresh(order, ["updated_at", "created_at", "saga"])
    response.headers["Location"] = f"/orders/{order_id}"
    return to_out(order)


@router.get("/orders", response_model=list[OrderOut])
async def list_orders(
    session: Session,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    status: str | None = None,
) -> list[OrderOut]:
    query = select(Order).order_by(Order.created_at.desc()).limit(limit)
    if status:
        query = query.where(Order.status == status.upper())
    return [to_out(o) for o in (await session.scalars(query)).unique()]


@router.get("/orders/events")
async def stream_events(
    request: Request,
    after: Annotated[int | None, Query(description="Only log entries after this id")] = None,
    last_event_id: Annotated[int | None, Header(alias="Last-Event-ID")] = None,
) -> StreamingResponse:
    """Server-Sent Events: every saga log entry as it happens (used by the dashboard)."""
    runtime: ServiceRuntime = request.app.state.runtime

    async def events() -> AsyncIterator[str]:
        cursor = last_event_id if last_event_id is not None else after
        if cursor is None:
            async with runtime.sessionmaker() as s:
                cursor = await s.scalar(select(SagaLog.id).order_by(SagaLog.id.desc()).limit(1))
            cursor = cursor or 0
        last_beat = datetime.now(UTC)
        yield "retry: 2000\n\n"
        while not await request.is_disconnected():
            async with runtime.sessionmaker() as s:
                rows = (
                    await s.execute(
                        select(SagaLog, Order.status)
                        .join(Order, Order.id == SagaLog.order_id)
                        .where(SagaLog.id > cursor)
                        .order_by(SagaLog.id)
                        .limit(200)
                    )
                ).all()
            for entry, status in rows:
                cursor = entry.id
                data = TimelineEntry.model_validate(entry).model_dump(mode="json")
                data.update(order_id=str(entry.order_id), order_status=status)
                yield f"id: {entry.id}\nevent: saga\ndata: {json.dumps(data)}\n\n"
            if (datetime.now(UTC) - last_beat).total_seconds() > 15:
                last_beat = datetime.now(UTC)
                yield ": keep-alive\n\n"
            if not rows:
                await asyncio.sleep(0.4)

    return StreamingResponse(
        events(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/orders/{order_id}", response_model=OrderDetail)
async def get_order(order_id: uuid.UUID, session: Session) -> OrderDetail:
    order = await session.get(Order, order_id)
    if order is None:
        raise HTTPException(404, "order not found")
    timeline = (
        await session.scalars(
            select(SagaLog).where(SagaLog.order_id == order_id).order_by(SagaLog.id)
        )
    ).all()
    return OrderDetail(
        **to_out(order).model_dump(),
        timeline=[TimelineEntry.model_validate(e) for e in timeline],
    )
