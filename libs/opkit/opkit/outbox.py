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

A row that fails (broker down, no queue bound for its routing key, a corrupt payload) is
retried with exponential back-off, so it never blocks the rows behind it.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from pydantic import ValidationError
from sqlalchemy import delete, event, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session

from opkit.envelope import Envelope
from opkit.logging import get_logger
from opkit.metrics import MESSAGES_PUBLISHED, OUTBOX_PENDING, OUTBOX_PUBLISH_ERRORS
from opkit.tables import inbox, outbox
from opkit.telemetry import inject_context

log = get_logger(__name__)

_DIRTY_KEY = "opkit_outbox_dirty"
_CALLBACKS_KEY = "opkit_after_commit"
_commit_listeners: list[Callable[[], None]] = []
PUBLISH_TIMEOUT = 10.0
"""Seconds to wait for the broker to confirm a batch before giving up on it."""
MAX_BACKOFF = 300.0
PURGE_BATCH = 1000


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


def after_commit(session: AsyncSession, callback: Callable[[], None]) -> None:
    """Run ``callback`` once the caller's transaction commits (never if it rolls back).

    Used for side effects that must not happen twice when a transaction is retried, such
    as incrementing a Prometheus counter.
    """
    session.info.setdefault(_CALLBACKS_KEY, []).append(callback)


@event.listens_for(Session, "after_commit")
def _wake_relays_after_commit(session: Session) -> None:
    # Wake the in-process relay right after a commit that staged messages, so the happy
    # path has millisecond latency while polling remains the safety net.
    if session.info.pop(_DIRTY_KEY, False):
        for listener in _commit_listeners:
            listener()
    for callback in session.info.pop(_CALLBACKS_KEY, []):
        callback()


@event.listens_for(Session, "after_rollback")
def _forget_after_rollback(session: Session) -> None:
    session.info.pop(_DIRTY_KEY, None)
    session.info.pop(_CALLBACKS_KEY, None)


def backoff(attempts: int) -> timedelta:
    """Delay before the next publish attempt of a row that failed ``attempts`` times."""
    return timedelta(seconds=min(2.0 ** (attempts - 1), MAX_BACKOFF))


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
        inbox_retention: timedelta = timedelta(days=7),
    ) -> None:
        self._sessionmaker = sessionmaker
        self._publisher = publisher
        self._service = service
        self._batch_size = batch_size
        self._poll_interval = poll_interval
        self._retention = retention
        self._inbox_retention = inbox_retention
        self._wakeup = asyncio.Event()

    def wake(self) -> None:
        self._wakeup.set()

    async def run_once(self) -> int:
        """Publish one batch. Returns how many rows were published."""
        async with self._sessionmaker() as session, session.begin():
            now = datetime.now(UTC)
            rows = (
                await session.execute(
                    select(outbox.c.id, outbox.c.routing_key, outbox.c.message, outbox.c.attempts)
                    .where(
                        outbox.c.published_at.is_(None),
                        or_(outbox.c.next_attempt_at.is_(None), outbox.c.next_attempt_at <= now),
                    )
                    .order_by(outbox.c.created_at)
                    .limit(self._batch_size)
                    .with_for_update(skip_locked=True)
                )
            ).all()
            if not rows:
                return 0
            failed: list[tuple[Any, BaseException]] = []
            ready: list[tuple[Any, bytes]] = []
            for row in rows:  # one corrupt row must not stop the others
                try:
                    ready.append((row, Envelope.model_validate(row.message).to_bytes()))
                except ValidationError as exc:
                    failed.append((row, exc))
            # Publish the whole batch at once: publisher confirms are pipelined, so the
            # batch costs about one broker round-trip instead of one per message. The
            # timeout keeps a slow broker from holding these row locks indefinitely.
            try:
                async with asyncio.timeout(PUBLISH_TIMEOUT):
                    results = await asyncio.gather(
                        *(
                            self._publisher.publish(row.routing_key, body, message_id=str(row.id))
                            for row, body in ready
                        ),
                        return_exceptions=True,
                    )
            except TimeoutError as timeout:
                results = [timeout] * len(ready)
            for (row, _), result in zip(ready, results, strict=True):
                if result is not None:
                    failed.append((row, result))
            sent = [row.id for (row, _), r in zip(ready, results, strict=True) if r is None]
            if sent:
                await session.execute(
                    update(outbox)
                    .where(outbox.c.id.in_(sent))
                    .values(published_at=now, attempts=outbox.c.attempts + 1, last_error=None)
                )
            for row, error in failed:
                OUTBOX_PUBLISH_ERRORS.labels(self._service).inc()
                attempts = row.attempts + 1
                await session.execute(
                    update(outbox)
                    .where(outbox.c.id == row.id)
                    .values(
                        attempts=attempts,
                        last_error=repr(error)[:500],
                        next_attempt_at=now + backoff(attempts),
                    )
                )
                log.warning(
                    "outbox_publish_failed",
                    outbox_id=str(row.id),
                    routing_key=row.routing_key,
                    attempts=attempts,
                    error=repr(error),
                )
        if sent:
            MESSAGES_PUBLISHED.labels(self._service).inc(len(sent))
        return len(sent)

    async def pending(self) -> int:
        async with self._sessionmaker() as session:
            count = await session.scalar(
                select(func.count()).select_from(outbox).where(outbox.c.published_at.is_(None))
            )
        return int(count or 0)

    async def purge_published(self) -> int:
        """Delete published outbox rows and old inbox rows, in small batches."""
        now = datetime.now(UTC)
        deleted = 0
        for table, key, column, cutoff in (
            (outbox, outbox.c.id, outbox.c.published_at, now - self._retention),
            (inbox, inbox.c.message_id, inbox.c.processed_at, now - self._inbox_retention),
        ):
            while True:
                async with self._sessionmaker() as session, session.begin():
                    batch = select(key).where(column < cutoff).limit(PURGE_BATCH)
                    result = await session.execute(delete(table).where(key.in_(batch)))
                count = int(result.rowcount or 0)  # type: ignore[attr-defined]
                deleted += count
                if count < PURGE_BATCH:
                    break
        return deleted

    async def run(self) -> None:
        """Relay forever. Cancel the task to stop."""
        _commit_listeners.append(self.wake)
        loop = asyncio.get_running_loop()
        last_gauge = last_purge = 0.0
        try:
            while True:
                try:
                    while await self.run_once() == self._batch_size:
                        pass  # drain a backlog without waiting
                    if loop.time() - last_gauge > 10:
                        last_gauge = loop.time()
                        OUTBOX_PENDING.labels(self._service).set(await self.pending())
                    if loop.time() - last_purge > 60:
                        last_purge = loop.time()
                        await self.purge_published()
                except asyncio.CancelledError:
                    raise
                except Exception:  # keep relaying through DB or broker outages
                    log.exception("outbox_relay_error")
                    await asyncio.sleep(1)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._wakeup.wait(), timeout=self._poll_interval)
                self._wakeup.clear()
        finally:
            _commit_listeners.remove(self.wake)
