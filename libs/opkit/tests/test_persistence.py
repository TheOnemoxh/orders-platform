"""Outbox, inbox and migrations against a real Postgres."""

import asyncio
import contextlib
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from sqlalchemy import func, select, update

from opkit.envelope import Envelope, event
from opkit.inbox import claim
from opkit.migrate import (
    OPKIT_MIGRATIONS,
    MigrationChangedError,
    apply_migrations,
    to_asyncpg_dsn,
)
from opkit.outbox import OutboxRelay, add_to_outbox, after_commit, backoff
from opkit.tables import inbox, outbox


class FakePublisher:
    def __init__(self, fail_on: int | None = None) -> None:
        self.published: list[tuple[str, Envelope]] = []
        self.fail_on = fail_on
        self.calls = 0

    async def publish(self, routing_key: str, body: bytes, *, message_id: str) -> None:
        call, self.calls = self.calls, self.calls + 1
        if self.fail_on is not None and call == self.fail_on:
            raise ConnectionError("broker down")
        self.published.append((routing_key, Envelope.from_bytes(body)))


async def test_outbox_rows_are_only_visible_if_the_transaction_commits(
    make_db, sessions_for
) -> None:
    sessions = sessions_for(await make_db())
    committed = event("order.confirmed", uuid4(), "test", {"n": 1})
    rolled_back = event("order.confirmed", uuid4(), "test", {"n": 2})

    async with sessions() as s, s.begin():
        await add_to_outbox(s, committed)
    async with sessions() as s:
        await s.begin()
        await add_to_outbox(s, rolled_back)
        await s.rollback()

    publisher = FakePublisher()
    relay = OutboxRelay(sessions, publisher, "test")
    assert await relay.run_once() == 1
    assert [e.message_id for _, e in publisher.published] == [committed.message_id]
    assert publisher.published[0][0] == "evt.order.confirmed"
    assert await relay.pending() == 0
    assert await relay.run_once() == 0  # nothing is published twice


async def test_failed_publish_is_retried_without_blocking_the_rest(make_db, sessions_for) -> None:
    sessions = sessions_for(await make_db())
    envelopes = [event("order.confirmed", uuid4(), "test", {"n": i}) for i in range(5)]
    for e in envelopes:
        async with sessions() as s, s.begin():
            await add_to_outbox(s, e)

    publisher = FakePublisher(fail_on=2)  # the third publish of the batch fails
    relay = OutboxRelay(sessions, publisher, "test")
    assert await relay.run_once() == 4
    async with sessions() as s:
        failed = await s.scalar(select(outbox.c.last_error).where(outbox.c.published_at.is_(None)))
    assert failed is not None and "broker down" in failed

    publisher.fail_on = None
    assert await relay.run_once() == 0  # backing off: not retried on the very next poll
    async with sessions() as s, s.begin():
        await s.execute(update(outbox).values(next_attempt_at=datetime.now(UTC)))
    assert await relay.run_once() == 1
    assert sorted(e.payload["n"] for _, e in publisher.published) == [0, 1, 2, 3, 4]
    assert await relay.pending() == 0


async def test_corrupt_row_backs_off_without_blocking_the_batch(make_db, sessions_for) -> None:
    sessions = sessions_for(await make_db())
    async with sessions() as s, s.begin():
        await s.execute(
            outbox.insert().values(
                id=uuid4(),
                routing_key="evt.order.confirmed",
                message={"not": "an envelope"},
                created_at=datetime.now(UTC) - timedelta(seconds=1),  # first in line
                attempts=0,
            )
        )
        await add_to_outbox(s, event("order.confirmed", uuid4(), "test", {"n": 1}))
    publisher = FakePublisher()
    relay = OutboxRelay(sessions, publisher, "test")
    assert await relay.run_once() == 1
    async with sessions() as s:
        bad = (await s.execute(select(outbox).where(outbox.c.published_at.is_(None)))).one()
    assert bad.attempts == 1 and "validation error" in bad.last_error
    assert bad.next_attempt_at > datetime.now(UTC)


def test_backoff_doubles_up_to_a_cap() -> None:
    assert [backoff(n).total_seconds() for n in (1, 2, 3, 4)] == [1, 2, 4, 8]
    assert backoff(50).total_seconds() == 300


async def test_after_commit_runs_only_when_the_transaction_commits(make_db, sessions_for) -> None:
    sessions = sessions_for(await make_db())
    calls: list[str] = []
    async with sessions() as s, s.begin():
        after_commit(s, lambda: calls.append("committed"))
    with contextlib.suppress(RuntimeError):
        async with sessions() as s, s.begin():
            after_commit(s, lambda: calls.append("rolled back"))
            raise RuntimeError
    assert calls == ["committed"]


async def test_two_relays_never_publish_the_same_row(make_db, sessions_for) -> None:
    sessions = sessions_for(await make_db())
    for i in range(200):
        async with sessions() as s, s.begin():
            await add_to_outbox(s, event("order.confirmed", uuid4(), "test", {"n": i}))
    a, b = FakePublisher(), FakePublisher()
    relays = [OutboxRelay(sessions, p, "test", batch_size=10) for p in (a, b)]

    async def drain(relay: OutboxRelay) -> None:
        while await relay.run_once():
            await asyncio.sleep(0)

    await asyncio.gather(*(drain(r) for r in relays))
    ids = [e.message_id for _, e in a.published + b.published]
    assert len(ids) == 200 and len(set(ids)) == 200


async def test_add_to_outbox_captures_trace_context(make_db, sessions_for) -> None:
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider

    sessions = sessions_for(await make_db())
    tracer = TracerProvider().get_tracer("test")
    with tracer.start_as_current_span("request"):
        async with sessions() as s, s.begin():
            staged = await add_to_outbox(s, event("order.confirmed", uuid4(), "test", {}))
    assert staged.trace["traceparent"].startswith("00-")
    assert trace.get_current_span() is not None


async def test_inbox_claims_each_message_once_per_consumer(make_db, sessions_for) -> None:
    sessions = sessions_for(await make_db())
    message_id = uuid4()
    async with sessions() as s, s.begin():
        assert await claim(s, message_id, "payment-service", "payment.charge")
        assert not await claim(s, message_id, "payment-service", "payment.charge")
        assert await claim(s, message_id, "audit-service", "payment.charge")


async def test_inbox_claim_is_undone_when_the_handler_fails(make_db, sessions_for) -> None:
    sessions = sessions_for(await make_db())
    message_id = uuid4()
    async with sessions() as s:
        await s.begin()
        assert await claim(s, message_id, "c", "t")
        await s.rollback()  # handler raised: effect and claim disappear together
    async with sessions() as s, s.begin():
        assert await claim(s, message_id, "c", "t")


async def test_purge_removes_only_old_published_rows(make_db, sessions_for) -> None:
    from datetime import timedelta

    sessions = sessions_for(await make_db())
    async with sessions() as s, s.begin():
        await add_to_outbox(s, event("order.confirmed", uuid4(), "test", {}))
    relay = OutboxRelay(sessions, FakePublisher(), "test", retention=timedelta(0))
    await relay.run_once()
    async with sessions() as s, s.begin():
        await add_to_outbox(s, event("order.confirmed", uuid4(), "test", {}))
    assert await relay.purge_published() == 1
    async with sessions() as s:
        assert await s.scalar(select(func.count()).select_from(outbox)) == 1


async def test_purge_prunes_the_inbox_by_age(make_db, sessions_for) -> None:
    sessions = sessions_for(await make_db())
    old, recent = uuid4(), uuid4()
    async with sessions() as s, s.begin():
        await claim(s, old, "svc", "order.confirmed")
        await claim(s, recent, "svc", "order.confirmed")
        await s.execute(
            update(inbox)
            .where(inbox.c.message_id == old)
            .values(processed_at=datetime.now(UTC) - timedelta(days=8))
        )
    relay = OutboxRelay(sessions, FakePublisher(), "test", inbox_retention=timedelta(days=7))
    assert await relay.purge_published() == 1
    async with sessions() as s:
        assert await s.scalar(select(inbox.c.message_id)) == recent


async def test_migrations_are_idempotent_and_safe_to_run_concurrently(
    postgres_url, tmp_path: Path
) -> None:
    name = f"test_{uuid4().hex[:12]}"
    admin = await asyncpg.connect(to_asyncpg_dsn(postgres_url))
    await admin.execute(f'CREATE DATABASE "{name}"')
    await admin.close()
    url = f"{postgres_url.rsplit('/', 1)[0]}/{name}"
    (tmp_path / "0001_t.sql").write_text("CREATE TABLE t (id int); INSERT INTO t VALUES (1);")
    sources = [("opkit", OPKIT_MIGRATIONS), ("svc", tmp_path)]

    results = await asyncio.gather(*(apply_migrations(url, sources) for _ in range(4)))
    applied = len(list(OPKIT_MIGRATIONS.glob("*.sql"))) + 1
    assert sorted(len(r) for r in results) == [0, 0, 0, applied]  # exactly one replica did it
    assert await apply_migrations(url, sources) == []

    conn = await asyncpg.connect(to_asyncpg_dsn(url))
    assert await conn.fetchval("SELECT count(*) FROM t") == 1
    await conn.close()

    # Editing a migration that already ran is refused instead of silently skipped.
    (tmp_path / "0001_t.sql").write_text("CREATE TABLE t (id bigint);")
    with pytest.raises(MigrationChangedError, match=r"svc/0001_t\.sql"):
        await apply_migrations(url, sources)


async def test_connect_waits_for_the_database_then_gives_up() -> None:
    import pytest

    from opkit.migrate import connect

    with pytest.raises(OSError):
        await connect("postgresql+asyncpg://u:p@127.0.0.1:1/db", attempts=2, delay=0.01)
