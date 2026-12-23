from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator


class OrderItemIn(BaseModel):
    sku: str = Field(pattern=r"^[A-Z0-9-]{3,32}$", examples=["KB-MECH-01"])
    quantity: int = Field(ge=1, le=100)


class Address(BaseModel):
    line1: str = Field(min_length=1, max_length=200)
    city: str = Field(min_length=1, max_length=100)
    country: str = Field(pattern=r"^[A-Z]{2}$", description="ISO 3166-1 alpha-2")
    postal_code: str | None = Field(default=None, max_length=20)


class CreateOrder(BaseModel):
    customer_id: str = Field(min_length=1, max_length=100)
    items: list[OrderItemIn] = Field(min_length=1, max_length=20)
    shipping_address: Address
    currency: Literal["USD"] = "USD"

    @field_validator("items")
    @classmethod
    def unique_skus(cls, items: list[OrderItemIn]) -> list[OrderItemIn]:
        skus = [i.sku for i in items]
        if len(skus) != len(set(skus)):
            raise ValueError("each sku may appear only once; use quantity instead")
        return sorted(items, key=lambda i: i.sku)


class OrderItemOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    sku: str
    quantity: int
    unit_price_cents: int | None


class OrderOut(BaseModel):
    id: UUID
    customer_id: str
    status: str
    saga_state: str
    currency: str
    total_cents: int | None
    failure_reason: str | None
    items: list[OrderItemOut]
    shipping_address: dict[str, Any]
    payment_id: str | None
    shipment_id: str | None
    tracking_number: str | None
    stuck_in: str | None = None
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None


class TimelineEntry(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    at: datetime
    kind: str
    name: str
    state: str
    detail: dict[str, Any]


class OrderDetail(OrderOut):
    timeline: list[TimelineEntry]


class CancelOrder(BaseModel):
    reason: str | None = Field(default=None, max_length=200)


class StuckSaga(BaseModel):
    order_id: UUID
    state: str
    stuck_in: str | None
    compensation_attempts: int
    failure_reason: str | None
    updated_at: datetime


class PublicConfig(BaseModel):
    step_timeout_seconds: float
    retry_delays: list[float]
    compensation_retry_seconds: list[float]
    max_compensation_attempts: int
