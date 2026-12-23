"""RabbitMQ topology against a real broker: delivery, retries, dead letters, replay."""

import asyncio
from uuid import uuid4

import aio_pika
import pytest

from opkit.contracts import NonRetryableError
from opkit.envelope import Envelope, event
from opkit.messaging import EXCHANGE, Broker


async def wait_until(predicate, timeout: float = 10.0) -> None:  # type: ignore[no-untyped-def]
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.05)


@pytest.fixture
async def broker(rabbitmq_url: str):  # type: ignore[no-untyped-def]
    b = Broker(rabbitmq_url, f"test-{uuid4().hex[:6]}", retry_delays=(0.05, 0.1))
    await b.connect(attempts=30)
    yield b
    await b.close()


async def dlq_depth(url: str, queue: str) -> int:
    conn = await aio_pika.connect(url)
    try:
        channel = await conn.channel()
        q = await channel.declare_queue(f"{queue}.dlq", durable=True, passive=True)
        return int(q.declaration_result.message_count or 0)
    finally:
        await conn.close()


async def test_delivers_matching_routing_keys_only(broker: Broker) -> None:
    queue = f"q-{uuid4().hex[:6]}"
    received: list[Envelope] = []

    async def handler(envelope: Envelope) -> None:
        received.append(envelope)

    async def ignore(envelope: Envelope) -> None:
        pass

    await broker.subscribe(queue, ["evt.order.*"], handler)
    await broker.subscribe(f"{queue}-sink", ["evt.payment.*"], ignore)
    wanted = event("order.confirmed", uuid4(), "test", {})
    other = event("payment.charged", uuid4(), "test", {})
    for e in (other, wanted):
        await broker.publish(e.routing_key, e.to_bytes(), message_id=str(e.message_id))
    await wait_until(lambda: len(received) == 1)
    await asyncio.sleep(0.2)
    assert [e.message_id for e in received] == [wanted.message_id]


async def test_failing_message_is_retried_then_succeeds(broker: Broker) -> None:
    queue = f"q-{uuid4().hex[:6]}"
    attempts: list[int] = []

    async def flaky(envelope: Envelope) -> None:
        attempts.append(1)
        if len(attempts) < 3:
            raise RuntimeError("transient")

    await broker.subscribe(queue, ["evt.test.flaky"], flaky)
    e = event("test.flaky", uuid4(), "test", {})
    await broker.publish(e.routing_key, e.to_bytes(), message_id=str(e.message_id))
    await wait_until(lambda: len(attempts) == 3)


async def test_message_is_dead_lettered_after_exhausting_retries_and_can_be_replayed(
    broker: Broker, rabbitmq_url: str
) -> None:
    queue = f"q-{uuid4().hex[:6]}"
    calls: list[int] = []
    healthy = asyncio.Event()

    async def handler(envelope: Envelope) -> None:
        calls.append(1)
        if not healthy.is_set():
            raise RuntimeError("permanent until fixed")

    await broker.subscribe(queue, ["evt.test.poison"], handler)
    e = event("test.poison", uuid4(), "test", {})
    await broker.publish(e.routing_key, e.to_bytes(), message_id=str(e.message_id))
    await wait_until(lambda: len(calls) == 3)  # first try + two retries
    await asyncio.sleep(0.3)
    assert await dlq_depth(rabbitmq_url, queue) == 1

    healthy.set()  # "deploy the fix", then re-drive the dead letter
    assert await broker.replay_dead_letters(queue) == 1
    await wait_until(lambda: len(calls) == 4)
    assert await dlq_depth(rabbitmq_url, queue) == 0


async def test_unparseable_message_goes_straight_to_dlq(broker: Broker, rabbitmq_url: str) -> None:
    queue = f"q-{uuid4().hex[:6]}"
    calls: list[int] = []

    async def handler(envelope: Envelope) -> None:
        calls.append(1)

    await broker.subscribe(queue, ["evt.test.garbage"], handler)
    conn = await aio_pika.connect(rabbitmq_url)
    channel = await conn.channel()
    exchange = await channel.get_exchange(EXCHANGE)
    await exchange.publish(aio_pika.Message(b"not json"), routing_key="evt.test.garbage")
    await conn.close()
    await asyncio.sleep(0.5)
    assert calls == []
    assert await dlq_depth(rabbitmq_url, queue) == 1


async def test_unroutable_message_fails_instead_of_vanishing(broker: Broker) -> None:
    # No queue is bound for this key: the publish must fail so the outbox retries it.
    with pytest.raises(aio_pika.exceptions.DeliveryError):
        await broker.publish(f"evt.nobody.{uuid4().hex}", b"{}", message_id=str(uuid4()))


async def test_non_retryable_error_skips_the_retry_queues(
    broker: Broker, rabbitmq_url: str
) -> None:
    queue = f"q-{uuid4().hex[:6]}"
    attempts: list[int] = []

    async def broken_contract(envelope: Envelope) -> None:
        attempts.append(1)
        raise NonRetryableError("payload breaks its contract")

    await broker.subscribe(queue, ["evt.test.broken"], broken_contract)
    e = event("test.broken", uuid4(), "test", {})
    await broker.publish(e.routing_key, e.to_bytes(), message_id=str(e.message_id))
    await wait_until(lambda: len(attempts) == 1)
    await asyncio.sleep(0.4)  # longer than every retry delay of this broker
    assert len(attempts) == 1
    assert await dlq_depth(rabbitmq_url, queue) == 1
