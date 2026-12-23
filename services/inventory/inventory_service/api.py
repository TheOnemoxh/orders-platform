from __future__ import annotations

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from inventory_service.models import products, reservations
from opkit.service import get_session, require_admin

router = APIRouter(tags=["inventory"])
Session = Annotated[AsyncSession, Depends(get_session)]


class ProductOut(BaseModel):
    sku: str
    name: str
    price_cents: int
    stock_on_hand: int
    reserved: int
    available: int
    version: int


class StockUpdate(BaseModel):
    stock_on_hand: int = Field(ge=0, le=1_000_000)


class ReservationOut(BaseModel):
    order_id: UUID
    status: str
    items: list[dict[str, Any]]
    total_cents: int | None
    reason: str | None


def _product(row: Any) -> ProductOut:
    return ProductOut(
        sku=row.sku,
        name=row.name,
        price_cents=row.price_cents,
        stock_on_hand=row.stock_on_hand,
        reserved=row.reserved,
        available=row.stock_on_hand - row.reserved,
        version=row.version,
    )


@router.get("/products", response_model=list[ProductOut])
async def list_products(session: Session) -> list[ProductOut]:
    rows = (await session.execute(select(products).order_by(products.c.price_cents))).all()
    return [_product(r) for r in rows]


@router.get("/products/{sku}", response_model=ProductOut)
async def get_product(sku: str, session: Session) -> ProductOut:
    row = (await session.execute(select(products).where(products.c.sku == sku))).first()
    if row is None:
        raise HTTPException(404, "product not found")
    return _product(row)


@router.put(
    "/products/{sku}/stock", response_model=ProductOut, dependencies=[Depends(require_admin)]
)
async def set_stock(sku: str, body: StockUpdate, session: Session) -> ProductOut:
    """Restock (or count) a product. Stock can never drop below what is reserved."""
    async with session.begin():
        row = (
            await session.execute(select(products).where(products.c.sku == sku).with_for_update())
        ).first()
        if row is None:
            raise HTTPException(404, "product not found")
        if body.stock_on_hand < row.reserved:
            raise HTTPException(
                409, f"{row.reserved} units are reserved; stock cannot go below that"
            )
        await session.execute(
            update(products)
            .where(products.c.sku == sku)
            .values(
                stock_on_hand=body.stock_on_hand,
                version=products.c.version + 1,
                updated_at=func.now(),
            )
        )
        updated = (await session.execute(select(products).where(products.c.sku == sku))).one()
    return _product(updated)


@router.get("/reservations/{order_id}", response_model=ReservationOut)
async def get_reservation(order_id: UUID, session: Session) -> ReservationOut:
    row = (
        await session.execute(select(reservations).where(reservations.c.order_id == order_id))
    ).first()
    if row is None:
        raise HTTPException(404, "reservation not found")
    return ReservationOut(
        order_id=row.order_id,
        status=row.status,
        items=row.items,
        total_cents=row.total_cents,
        reason=row.reason,
    )
