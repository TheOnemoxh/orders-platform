"""Idempotent consumption.

RabbitMQ (like every broker) delivers *at least once*: after a crash, a network blip or
a retry, the same message can arrive twice. Before a handler touches business tables it
claims the message id in ``inbox`` *in the same transaction*. A duplicate fails the claim
and becomes a no-op, so the effect happens exactly once.
"""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from opkit.tables import inbox


async def claim(session: AsyncSession, message_id: UUID, consumer: str, message_type: str) -> bool:
    """Return ``True`` the first time a consumer sees a message id, ``False`` afterwards."""
    stmt = (
        insert(inbox)
        .values(
            message_id=message_id,
            consumer=consumer,
            message_type=message_type,
            processed_at=datetime.now(UTC),
        )
        .on_conflict_do_nothing()
        .returning(inbox.c.message_id)
    )
    return (await session.execute(stmt)).first() is not None
