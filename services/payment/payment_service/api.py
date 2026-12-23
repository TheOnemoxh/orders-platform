from __future__ import annotations

from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from opkit.service import get_session
from payment_service.models import chaos, payments

MAX_LATENCY_MS = 15_000
"""Enough to show a step timing out, short enough that a visitor cannot park the demo."""

router = APIRouter(tags=["payments"])
Session = Annotated[AsyncSession, Depends(get_session)]


class PaymentOut(BaseModel):
    order_id: UUID
    payment_id: str
    customer_id: str | None
    amount_cents: int | None
    currency: str | None
    status: str
    reason: str | None
    created_at: datetime
    updated_at: datetime


class Chaos(BaseModel):
    failure_rate: float = Field(0, ge=0, le=1, description="Share of charges that fail transiently")
    latency_ms: int = Field(0, ge=0, le=MAX_LATENCY_MS)
    decline_all: bool = False


@router.get("/payments", response_model=list[PaymentOut])
async def list_payments(
    session: Session, limit: Annotated[int, Query(ge=1, le=200)] = 50
) -> list[PaymentOut]:
    rows = await session.execute(
        select(payments).order_by(payments.c.created_at.desc()).limit(limit)
    )
    return [PaymentOut.model_validate(r._mapping) for r in rows]


@router.get("/payments/{order_id}", response_model=PaymentOut)
async def get_payment(order_id: UUID, session: Session) -> PaymentOut:
    row = (await session.execute(select(payments).where(payments.c.order_id == order_id))).first()
    if row is None:
        raise HTTPException(404, "payment not found")
    return PaymentOut.model_validate(row._mapping)


@router.get("/admin/chaos", response_model=Chaos)
async def get_chaos(session: Session) -> Chaos:
    row = (await session.execute(select(chaos))).one()
    return Chaos.model_validate(row._mapping)


@router.put("/admin/chaos", response_model=Chaos)
async def set_chaos(body: Chaos, session: Session) -> Chaos:
    """Inject faults: latency, transient failures (retries/DLQ) or blanket declines."""
    async with session.begin():
        await session.execute(update(chaos).values(**body.model_dump()))
    return body
