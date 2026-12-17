from enum import StrEnum

from sqlalchemy import Boolean, Column, Date, DateTime, Integer, MetaData, Table, Text, Uuid, func
from sqlalchemy.dialects.postgresql import JSONB

metadata = MetaData()

shipments = Table(
    "shipments",
    metadata,
    Column("order_id", Uuid, primary_key=True),
    Column("shipment_id", Text, nullable=False),
    Column("status", Text, nullable=False),
    Column("carrier", Text),
    Column("tracking_number", Text),
    Column("eta", Date),
    Column("address", JSONB),
    Column("reason", Text),
    Column("created_at", DateTime(timezone=True), server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), server_default=func.now()),
)

chaos = Table(
    "chaos",
    metadata,
    Column("id", Integer, primary_key=True),
    Column("latency_ms", Integer, nullable=False),
    Column("fail_all", Boolean, nullable=False),
)


class Status(StrEnum):
    SCHEDULED = "SCHEDULED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
