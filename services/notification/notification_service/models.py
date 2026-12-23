from sqlalchemy import Column, DateTime, MetaData, Table, Text, Uuid, func
from sqlalchemy.types import BigInteger

metadata = MetaData()
notifications = Table(
    "notifications",
    metadata,
    Column("id", BigInteger, primary_key=True),
    Column("order_id", Uuid, nullable=False),
    Column("customer_id", Text),
    Column("channel", Text, nullable=False),
    Column("template", Text, nullable=False),
    Column("subject", Text, nullable=False),
    Column("body", Text, nullable=False),
    Column("created_at", DateTime(timezone=True), server_default=func.now()),
)
