from enum import StrEnum

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Float,
    Integer,
    MetaData,
    Table,
    Text,
    Uuid,
    func,
)

metadata = MetaData()

payments = Table(
    "payments",
    metadata,
    Column("order_id", Uuid, primary_key=True),
    Column("payment_id", Text, nullable=False),
    Column("customer_id", Text),
    Column("amount_cents", BigInteger),
    Column("currency", Text),
    Column("status", Text, nullable=False),
    Column("reason", Text),
    Column("created_at", DateTime(timezone=True), server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), server_default=func.now()),
)

chaos = Table(
    "chaos",
    metadata,
    Column("id", Integer, primary_key=True),
    Column("failure_rate", Float, nullable=False),
    Column("latency_ms", Integer, nullable=False),
    Column("decline_all", Boolean, nullable=False),
)


class Status(StrEnum):
    CHARGED = "CHARGED"
    DECLINED = "DECLINED"
    REFUNDED = "REFUNDED"
    VOIDED = "VOIDED"
