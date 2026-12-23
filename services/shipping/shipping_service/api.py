from __future__ import annotations

from datetime import date, datetime
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from opkit.service import get_session
from shipping_service.models import chaos, shipments

MAX_LATENCY_MS = 15_000
"""Enough to show a step timing out, short enough that a visitor cannot park the demo."""

router = APIRouter(tags=["shipping"])
Session = Annotated[AsyncSession, Depends(get_session)]


class ShipmentOut(BaseModel):
    order_id: UUID
    shipment_id: str
    status: str
    carrier: str | None
    tracking_number: str | None
    eta: date | None
    address: dict[str, Any] | None
    reason: str | None
    created_at: datetime


class Chaos(BaseModel):
    latency_ms: int = Field(0, ge=0, le=MAX_LATENCY_MS)
    fail_all: bool = False


@router.get("/shipments/{order_id}", response_model=ShipmentOut)
async def get_shipment(order_id: UUID, session: Session) -> ShipmentOut:
    row = (await session.execute(select(shipments).where(shipments.c.order_id == order_id))).first()
    if row is None:
        raise HTTPException(404, "shipment not found")
    return ShipmentOut.model_validate(row._mapping)


@router.get("/admin/chaos", response_model=Chaos)
async def get_chaos(session: Session) -> Chaos:
    return Chaos.model_validate((await session.execute(select(chaos))).one()._mapping)


@router.put("/admin/chaos", response_model=Chaos)
async def set_chaos(body: Chaos, session: Session) -> Chaos:
    async with session.begin():
        await session.execute(update(chaos).values(**body.model_dump()))
    return body
