"""Live saga events for the dashboard, with one database poll per process.

Every Server-Sent Events client used to poll Postgres on its own (about 2.5 queries per
second each). :class:`SagaEventHub` runs a single poller per process and fans each new
saga-log entry out to an in-memory queue per subscriber, so the database load no longer
grows with the number of open browsers. Each event carries the order's current status, so
the dashboard can update its list without fetching the order again.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncGenerator
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from opkit.logging import get_logger
from order_service.models import Order, Saga, SagaLog
from order_service.schemas import TimelineEntry

log = get_logger(__name__)

Event = tuple[int, str]


class TooManySubscribersError(Exception):
    pass


class SagaEventHub:
    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        *,
        interval: float = 0.4,
        max_subscribers: int = 200,
        queue_size: int = 1000,
    ) -> None:
        self._sessionmaker = sessionmaker
        self._interval = interval
        self._max_subscribers = max_subscribers
        self._queue_size = queue_size
        self._subscribers: set[asyncio.Queue[Event | None]] = set()
        self._cursor: int | None = None

    @property
    def subscribers(self) -> int:
        return len(self._subscribers)

    async def _fetch(self, after: int, upto: int | None = None, limit: int = 200) -> list[Event]:
        query = (
            select(SagaLog, Order.status, Saga)
            .join(Order, Order.id == SagaLog.order_id)
            .join(Saga, Saga.order_id == SagaLog.order_id)
            .where(SagaLog.id > after)
            .order_by(SagaLog.id)
            .limit(limit)
        )
        if upto is not None:
            query = query.where(SagaLog.id <= upto)
        async with self._sessionmaker() as session:
            rows = (await session.execute(query)).all()
        return [(entry.id, render(entry, status, row)) for entry, status, row in rows]

    async def _latest_id(self) -> int:
        async with self._sessionmaker() as session:
            latest = await session.scalar(select(SagaLog.id).order_by(SagaLog.id.desc()).limit(1))
        return int(latest or 0)

    async def poll_once(self) -> int:
        """Fetch new entries and hand them to every subscriber. Returns how many."""
        if not self._subscribers:
            self._cursor = None  # nobody listening: start from "now" when someone comes
            return 0
        if self._cursor is None:
            self._cursor = await self._latest_id()
        events = await self._fetch(self._cursor)
        for event in events:
            self._cursor = event[0]
            for queue in list(self._subscribers):
                try:
                    queue.put_nowait(event)
                except asyncio.QueueFull:  # a stalled client: drop it, the browser reconnects
                    self._subscribers.discard(queue)
                    with contextlib.suppress(asyncio.QueueFull):
                        queue.put_nowait(None)
        return len(events)

    async def run(self) -> None:
        while True:
            try:
                if await self.poll_once() == 0:
                    await asyncio.sleep(self._interval)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("event_hub_error")
                await asyncio.sleep(1)

    def subscribe(self) -> asyncio.Queue[Event | None]:
        """Register a subscriber now (or refuse it). Pass the queue to :meth:`stream`."""
        if len(self._subscribers) >= self._max_subscribers:
            raise TooManySubscribersError
        queue: asyncio.Queue[Event | None] = asyncio.Queue(self._queue_size)
        self._subscribers.add(queue)
        return queue

    async def stream(
        self, after: int | None, queue: asyncio.Queue[Event | None] | None = None
    ) -> AsyncGenerator[Event]:
        """Events after ``after`` (or from now on), live, until the caller stops."""
        queue = queue if queue is not None else self.subscribe()
        try:
            if self._cursor is None:
                self._cursor = await self._latest_id()
            last = 0
            if after is not None:
                # Catch up from the database (e.g. after a reconnect with Last-Event-ID),
                # then switch to the live queue, skipping anything already sent.
                for event in await self._fetch(after, self._cursor, limit=500):
                    last = event[0]
                    yield event
            while True:
                live = await queue.get()
                if live is None:
                    return
                if live[0] > last:
                    last = live[0]
                    yield live
        finally:
            self._subscribers.discard(queue)


def render(entry: SagaLog, status: str, row: Saga) -> str:
    data: dict[str, Any] = TimelineEntry.model_validate(entry).model_dump(mode="json")
    data.update(
        order_id=str(entry.order_id),
        order_status=status,
        saga_state=row.state,
        tracking_number=row.tracking_number,
        finished_at=row.finished_at.isoformat() if row.finished_at else None,
    )
    return f"id: {entry.id}\nevent: saga\ndata: {json.dumps(data)}\n\n"
