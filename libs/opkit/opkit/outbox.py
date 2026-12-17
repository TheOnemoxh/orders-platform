"""Transactional outbox.

The classic bug in event-driven systems is the *dual write*: commit to the database, then
publish to the broker. If the process dies in between, the event is lost; if the order is
reversed, consumers see an event for a change that was rolled back.

Here a service never publishes directly. It calls :func:`add_to_outbox` inside the same
transaction as its business change. :class:`OutboxRelay` later reads unpublished rows
(``FOR UPDATE SKIP LOCKED`` so several replicas can relay in parallel without stepping on
each other), publishes them with publisher confirms and marks them as sent.
Ordering is best effort (a failed message is retried after later ones); consumers never
rely on it, because the saga ignores out-of-order replies. A crash after
publishing but before marking means the row is published again: that is fine, because
every consumer is idempotent (see :mod:`opkit.inbox`).
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Protocol

from sqlalchemy import delete, event, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session

from opkit.envelope import Envelope
from opkit.logging import get_logger
from opkit.metrics import MESSAGES_PUBLISHED, OUTBOX_PENDING, OUTBOX_PUBLISH_ERRORS
from opkit.tables import outbox
from opkit.telemetry import inject_context

log = get_logger(__name__)

_DIRTY_KEY = "opkit_outbox_dirty"
_commit_listeners: list[Callable[[], None]] = []


class Publisher(Protocol):
    async def publish(self, routing_key: str, body: bytes, *, message_id: str) -> None: ...


async def add_to_outbox(session: AsyncSession, envelope: Envelope) -> Envelope:
    """Stage a message for publishing as part of the caller's transaction."""
    if not envelope.trace:
        envelope = envelope.model_copy(update={"trace": inject_context()})
    await session.execute(
        outbox.insert().values(
            id=envelope.message_id,
            routing_key=envelope.routing_key,
            message=envelope.model_dump(mode="json"),
            created_at=datetime.now(UTC),
            attempts=0,
        )
    )
    session.info[_DIRTY_KEY] = True
    return envelope


@event.listens_for(Session, "after_commit")
def _wake_relays_after_commit(session: Session) -> None:
    # Wake the in-process relay right after a commit that staged messages, so the happy
    # path has millisecond latency while polling remains the safety net.
    if session.info.pop(_DIRTY_KEY, False):
        for listener in _commit_listeners:
            listener()


class OutboxRelay:
    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        publisher: Publisher,
        service: str,
        *,
        batch_size: int = 100,
        poll_interval: float = 0.5,
        retention: timedelta = timedelta(hours=72),
    ) -> None:
        self._sessionmaker = sessionmaker
        self._publisher = publisher
        self._service = service
        self._batch_size = batch_size
        self._poll_interval = poll_interval
        self._retention = retention
        self._wakeup = asyncio.Event()

    def wake(self) -> None:
        self._wakeup.set()

    async def run_once(self) -> int:
        """Publish one batch. Returns how many rows were published."""
        published = 0
        async with self._sessionmaker() as session, session.begin():
            rows = (
                await session.execute(
                    select(outbox.c.id, outbox.c.routing_key, outbox.c.message)
                    .where(outbox.c.published_at.is_(None))
                    .order_by(outbox.c.created_at)
                    .limit(self._batch_size)
                    .with_for_update(skip_locked=True)
                )
            ).all()
            if not rows:
                return 0
            # Publish the whole batch at once: publisher confirms are pipelined, so the
            # batch costs about one broker round-trip instead of one per message.
            results = await asyncio.gather(
                *(
                    self._publisher.publish(
                        row.routing_key,
                        Envelope.model_validate(row.message).to_bytes(),
                        message_id=str(row.id),
                    )
                    for row in rows
                ),
                return_exceptions=True,
            )
            sent = [row.id for row, r in zip(rows, results, strict=True) if r is None]
            failed = [(row.id, r) for row, r in zip(rows, results, strict=True) if r is not None]
            now = datetime.now(UTC)
            if sent:
                await session.execute(
                    update(outbox)
                    .where(outbox.c.id.in_(sent))
                    .values(published_at=now, attempts=outbox.c.attempts + 1)
                )
            for row_id, exc in failed:
                OUTBOX_PUBLISH_ERRORS.labels(self._service).inc()
                await session.execute(
                    update(outbox)
                    .where(outbox.c.id == row_id)
                    .values(attempts=outbox.c.attempts + 1, last_error=repr(exc)[:500])
                )
                log.warning("outbox_publish_failed", outbox_id=str(row_id), error=repr(exc))
            published = len(sent)
        if published:
            MESSAGES_PUBLISHED.labels(self._service).inc(published)
        return published

    async def pending(self) -> int:
        async with self._sessionmaker() as session:
            count = await session.scalar(
                select(func.count()).select_from(outbox).where(outbox.c.published_at.is_(None))
            )
        return int(count or 0)

    async def purge_published(self) -> int:
        cutoff = datetime.now(UTC) - self._retention
        async with self._sessionmaker() as session, session.begin():
            result = await session.execute(delete(outbox).where(outbox.c.published_at < cutoff))
        return int(result.rowcount or 0)  # type: ignore[attr-defined]

    async def run(self) -> None:
        """Relay forever. Cancel the task to stop."""
        _commit_listeners.append(self.wake)
        loop = asyncio.get_running_loop()
        last_housekeeping = 0.0
        try:
            while True:
                try:
                    while await self.run_once() == self._batch_size:
                        pass  # drain a backlog without waiting
                    if loop.time() - last_housekeeping > 10:
                        last_housekeeping = loop.time()
                        OUTBOX_PENDING.labels(self._service).set(await self.pending())
                        await self.purge_published()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # keep relaying through DB or broker outages
                    log.error("outbox_relay_error", error=repr(exc))
                    await asyncio.sleep(1)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._wakeup.wait(), timeout=self._poll_interval)
                self._wakeup.clear()
        finally:
            _commit_listeners.remove(self.wake)
