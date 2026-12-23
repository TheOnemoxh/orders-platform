from __future__ import annotations

import asyncio
import contextlib
import hashlib
import uuid
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from opkit.outbox import after_commit
from opkit.service import ServiceRuntime, get_session, require_admin
from order_service import saga
from order_service.events import SagaEventHub, TooManySubscribersError
from order_service.metrics import IDEMPOTENT_REPLAYS, SAGAS_STARTED
from order_service.models import Order, OrderItem, Saga, SagaLog
from order_service.orchestrator import InvalidTransitionError, apply, operator_step, record, to_data
from order_service.schemas import (
    CancelOrder,
    CreateOrder,
    OrderDetail,
    OrderItemOut,
    OrderOut,
    PublicConfig,
    StuckSaga,
    TimelineEntry,
)
from order_service.settings import Settings

router = APIRouter(tags=["orders"])
admin = APIRouter(prefix="/admin", tags=["operations"], dependencies=[Depends(require_admin)])
Session = Annotated[AsyncSession, Depends(get_session)]
TIMELINE_LIMIT = 500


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
        stuck_in=s.stuck_in,
        created_at=order.created_at,
        updated_at=order.updated_at,
        finished_at=s.finished_at,
    )


def _settings(request: Request) -> Settings:
    runtime: ServiceRuntime = request.app.state.runtime
    settings = runtime.settings
    if not isinstance(settings, Settings):  # pragma: no cover - wiring invariant
        raise TypeError("order routes need order_service.settings.Settings")
    return settings


def _timeout(request: Request) -> timedelta:
    return timedelta(seconds=_settings(request).step_timeout_seconds)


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
            .on_conflict_do_nothing(index_elements=[Order.customer_id, Order.idempotency_key])
            .returning(Order.id)
        )
        if inserted is None:
            existing = await session.scalar(
                select(Order).where(
                    Order.customer_id == body.customer_id,
                    Order.idempotency_key == idempotency_key,
                )
            )
            if existing is None:  # pragma: no cover - the conflict proves it exists
                raise HTTPException(409, "concurrent request with the same Idempotency-Key")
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
        if order is None:  # pragma: no cover - inserted just above
            raise HTTPException(500, "order vanished")
        record(session, order_id, "state", "order accepted", row.state, body.model_dump())
        await apply(
            session, order, row, saga.start(to_data(order, row)), step_timeout=_timeout(request)
        )
        after_commit(session, SAGAS_STARTED.inc)
    await session.refresh(order, ["updated_at", "created_at", "saga"])
    response.headers["Location"] = f"/orders/{order_id}"
    return to_out(order)


@router.get("/orders", response_model=list[OrderOut])
async def list_orders(
    session: Session,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    status: str | None = None,
    before: Annotated[
        datetime | None, Query(description="Cursor: only orders created before this time")
    ] = None,
) -> list[OrderOut]:
    """Newest first. Pass the last ``created_at`` you got as ``before`` for the next page."""
    query = select(Order).order_by(Order.created_at.desc()).limit(limit)
    if status:
        query = query.where(Order.status == status.upper())
    if before is not None:
        query = query.where(Order.created_at < before)
    return [to_out(o) for o in (await session.scalars(query)).unique()]


@router.get("/config", response_model=PublicConfig)
async def public_config(request: Request) -> PublicConfig:
    """The timing knobs the dashboard explains to visitors, so its text never goes stale."""
    settings = _settings(request)
    return PublicConfig(
        step_timeout_seconds=settings.step_timeout_seconds,
        retry_delays=list(settings.retry_delays),
        compensation_retry_seconds=list(settings.compensation_retry_seconds),
        max_compensation_attempts=settings.max_compensation_attempts,
    )


@router.get("/orders/events")
async def stream_events(
    request: Request,
    after: Annotated[int | None, Query(description="Only log entries after this id")] = None,
    last_event_id: Annotated[int | None, Header(alias="Last-Event-ID")] = None,
) -> StreamingResponse:
    """Server-Sent Events: every saga log entry as it happens (used by the dashboard).

    Each event also carries the order's current status and saga state.
    """
    runtime: ServiceRuntime = request.app.state.runtime
    hub: SagaEventHub = runtime.extensions["events"]
    cursor = last_event_id if last_event_id is not None else after
    try:
        queue = hub.subscribe()
    except TooManySubscribersError:
        raise HTTPException(503, "too many live viewers; try again in a minute") from None
    stream = hub.stream(cursor, queue)

    async def events() -> AsyncIterator[str]:
        loop = asyncio.get_running_loop()
        yield "retry: 2000\n\n"
        last_beat = loop.time()
        pending: asyncio.Future[tuple[int, str] | None] | None = None
        try:
            while not await request.is_disconnected():
                pending = pending or asyncio.ensure_future(anext(stream, None))
                done, _ = await asyncio.wait({pending}, timeout=1)  # re-check the client
                if not done:
                    if loop.time() - last_beat > 15:
                        last_beat = loop.time()
                        yield ": keep-alive\n\n"
                    continue
                event, pending = pending.result(), None
                if event is None:
                    return
                yield event[1]
        finally:
            if pending is not None:
                pending.cancel()
                with contextlib.suppress(asyncio.CancelledError, StopAsyncIteration):
                    await pending
            await stream.aclose()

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
            select(SagaLog)
            .where(SagaLog.order_id == order_id)
            .order_by(SagaLog.id.desc())
            .limit(TIMELINE_LIMIT)
        )
    ).all()
    return OrderDetail(
        **to_out(order).model_dump(),
        timeline=[TimelineEntry.model_validate(e) for e in reversed(timeline)],
    )


async def _operator_action(
    request: Request, session: AsyncSession, order_id: uuid.UUID, action: str, reason: str | None
) -> OrderOut:
    async with session.begin():
        try:
            loaded = await operator_step(
                session, order_id, action, step_timeout=_timeout(request), reason=reason
            )
        except InvalidTransitionError as exc:
            raise HTTPException(409, str(exc)) from None
        if loaded is None:
            raise HTTPException(404, "order not found")
        order, _ = loaded
    await session.refresh(order, ["updated_at", "saga"])
    return to_out(order)


@router.post(
    "/orders/{order_id}/cancel",
    status_code=202,
    response_model=OrderOut,
    responses={409: {"description": "Already cancelled, or being cancelled"}},
)
async def cancel_order(
    order_id: uuid.UUID, request: Request, session: Session, body: CancelOrder | None = None
) -> OrderOut:
    """Cancel an order. A confirmed order is undone too: shipment, charge and stock."""
    reason = (body.reason if body else None) or "cancelled by the customer"
    return await _operator_action(request, session, order_id, "cancel", reason)


@admin.get("/sagas", response_model=list[StuckSaga])
async def list_sagas(
    session: Session,
    state: str = saga.SagaState.REQUIRES_ATTENTION.value,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> list[StuckSaga]:
    """Sagas in a given state (by default the ones waiting for an operator)."""
    rows = await session.execute(
        select(Saga, Order.failure_reason)
        .join(Order, Order.id == Saga.order_id)
        .where(Saga.state == state.upper())
        .order_by(Saga.updated_at)
        .limit(limit)
    )
    return [
        StuckSaga(
            order_id=row.order_id,
            state=row.state,
            stuck_in=row.stuck_in,
            compensation_attempts=row.compensation_attempts,
            failure_reason=reason,
            updated_at=row.updated_at,
        )
        for row, reason in rows
    ]


@admin.post("/orders/{order_id}/resume", status_code=202, response_model=OrderOut)
async def resume_order(order_id: uuid.UUID, request: Request, session: Session) -> OrderOut:
    """Re-send a stuck compensation with a fresh retry budget (once the service is back)."""
    return await _operator_action(request, session, order_id, "resume", None)
