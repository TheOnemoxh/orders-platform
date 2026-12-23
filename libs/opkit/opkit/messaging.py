"""RabbitMQ topology and a small broker client on top of aio-pika.

Topology (all durable)::

    platform        topic exchange   every command (cmd.*) and event (evt.*)
    platform.retry  direct exchange  parks failed messages in delay queues
    platform.dlx    direct exchange  receives messages that exhausted their retries

For each consuming service ``<q>``::

    <q>             quorum queue, bound to the routing keys the service handles
    <q>.retry.<ms>  one queue per retry delay with a fixed TTL (``<q>.retry.2000ms``);
                    when it expires the message is dead-lettered back into <q>. One
                    queue per delay avoids the head-of-line blocking you get with
                    per-message TTLs in one queue, and naming it by its delay means
                    changing ``RETRY_DELAYS`` never clashes with queues already declared.
    <q>.dlq         messages that failed every attempt, kept for inspection and replay
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Sequence

import aio_pika
from aio_pika.abc import (
    AbstractChannel,
    AbstractExchange,
    AbstractIncomingMessage,
    AbstractRobustConnection,
)
from pydantic import ValidationError

from opkit.contracts import NonRetryableError
from opkit.envelope import Envelope
from opkit.logging import get_logger
from opkit.metrics import MESSAGE_HANDLE_SECONDS, MESSAGES_CONSUMED

EXCHANGE = "platform"
RETRY_EXCHANGE = "platform.retry"
DEAD_LETTER_EXCHANGE = "platform.dlx"
DEFAULT_RETRY_DELAYS: tuple[float, ...] = (0.5, 1.0, 2.0, 4.0)
ATTEMPT_HEADER = "x-attempt"

Handler = Callable[[Envelope], Awaitable[None]]


def retry_queue_name(queue: str, delay: float) -> str:
    return f"{queue}.retry.{int(delay * 1000)}ms"


log = get_logger(__name__)


class Broker:
    def __init__(
        self, url: str, service: str, retry_delays: Sequence[float] = DEFAULT_RETRY_DELAYS
    ) -> None:
        self._url = url
        self._service = service
        self._retry_delays = tuple(retry_delays)
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None
        self._exchange: AbstractExchange | None = None
        self._retry_exchange: AbstractExchange | None = None
        self._consumer_channels: list[AbstractChannel] = []

    @property
    def is_connected(self) -> bool:
        return self._connection is not None and not self._connection.is_closed

    @property
    def is_consuming(self) -> bool:
        """True when every consumer channel is still open."""
        return all(not channel.is_closed for channel in self._consumer_channels)

    async def connect(self, attempts: int = 60, delay: float = 1.0) -> None:
        for attempt in range(1, attempts + 1):
            try:
                self._connection = await aio_pika.connect_robust(
                    self._url, client_properties={"connection_name": self._service}
                )
                break
            except (OSError, aio_pika.exceptions.AMQPConnectionError) as exc:
                if attempt == attempts:
                    raise
                log.info("broker_not_ready", attempt=attempt, error=repr(exc))
                await asyncio.sleep(delay)
        if self._connection is None:  # pragma: no cover - loop above raises first
            raise RuntimeError("could not connect to the broker")
        # Publisher confirms: publish() returns only once the broker has the message.
        # on_return_raises: a message no queue is bound for fails loudly (and the outbox
        # retries it) instead of being dropped by the exchange.
        self._channel = await self._connection.channel(
            publisher_confirms=True, on_return_raises=True
        )
        self._exchange, self._retry_exchange = await self._declare_exchanges(self._channel)

    @staticmethod
    async def _declare_exchanges(
        channel: AbstractChannel,
    ) -> tuple[AbstractExchange, AbstractExchange]:
        exchange = await channel.declare_exchange(
            EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True
        )
        retry = await channel.declare_exchange(
            RETRY_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True
        )
        await channel.declare_exchange(
            DEAD_LETTER_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True
        )
        return exchange, retry

    async def publish(
        self,
        routing_key: str,
        body: bytes,
        *,
        message_id: str,
        headers: dict[str, str | int] | None = None,
    ) -> None:
        if self._exchange is None:
            raise RuntimeError("broker is not connected")
        await self._exchange.publish(
            aio_pika.Message(
                body,
                message_id=message_id,
                content_type="application/json",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                headers=dict(headers or {}),
                app_id=self._service,
            ),
            routing_key=routing_key,
        )

    async def declare_queue(self, queue: str, bindings: Sequence[str]) -> None:
        """Declare ``queue`` with its retry and dead-letter queues and bind it."""
        if self._channel is None:
            raise RuntimeError("broker is not connected")
        channel = self._channel
        dlq = await channel.declare_queue(f"{queue}.dlq", durable=True)
        await dlq.bind(DEAD_LETTER_EXCHANGE, routing_key=queue)
        main = await channel.declare_queue(
            queue,
            durable=True,
            arguments={
                "x-queue-type": "quorum",
                "x-dead-letter-exchange": DEAD_LETTER_EXCHANGE,
                "x-dead-letter-routing-key": queue,
            },
        )
        for delay in sorted(set(self._retry_delays)):
            name = retry_queue_name(queue, delay)
            retry_queue = await channel.declare_queue(
                name,
                durable=True,
                arguments={
                    "x-message-ttl": int(delay * 1000),
                    "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": queue,
                },
            )
            await retry_queue.bind(RETRY_EXCHANGE, routing_key=name)
        for binding in bindings:
            await main.bind(EXCHANGE, routing_key=binding)

    async def subscribe(
        self, queue: str, bindings: Sequence[str], handler: Handler, prefetch: int = 16
    ) -> None:
        if self._connection is None:
            raise RuntimeError("broker is not connected")
        await self.declare_queue(queue, bindings)
        channel = await self._connection.channel()
        await channel.set_qos(prefetch_count=prefetch)
        self._consumer_channels.append(channel)
        main = await channel.get_queue(queue, ensure=False)

        async def on_message(message: AbstractIncomingMessage) -> None:
            await self._dispatch(queue, message, handler)

        await main.consume(on_message)
        log.info("subscribed", queue=queue, bindings=list(bindings))

    async def _dispatch(
        self, queue: str, message: AbstractIncomingMessage, handler: Handler
    ) -> None:
        try:
            envelope = Envelope.from_bytes(message.body)
        except ValidationError as exc:
            # A poison message will never succeed: dead-letter it straight away.
            MESSAGES_CONSUMED.labels(self._service, "unknown", "invalid").inc()
            log.error("invalid_message", queue=queue, error=str(exc)[:500])
            await message.reject(requeue=False)
            return

        attempt = int(str((message.headers or {}).get(ATTEMPT_HEADER, 0)))
        started = time.perf_counter()
        try:
            await handler(envelope)
        except Exception as exc:
            await self._retry_or_dead_letter(queue, message, envelope, attempt, exc)
            return
        finally:
            MESSAGE_HANDLE_SECONDS.labels(self._service, envelope.type).observe(
                time.perf_counter() - started
            )
        MESSAGES_CONSUMED.labels(self._service, envelope.type, "ok").inc()
        await message.ack()

    async def _retry_or_dead_letter(
        self,
        queue: str,
        message: AbstractIncomingMessage,
        envelope: Envelope,
        attempt: int,
        exc: Exception,
    ) -> None:
        retryable = not isinstance(exc, NonRetryableError)
        if retryable and attempt < len(self._retry_delays) and self._retry_exchange is not None:
            next_attempt = attempt + 1
            log.warning(
                "message_retry_scheduled",
                type=envelope.type,
                message_id=str(envelope.message_id),
                attempt=next_attempt,
                delay=self._retry_delays[attempt],
                error=repr(exc),
            )
            await self._retry_exchange.publish(
                aio_pika.Message(
                    message.body,
                    message_id=message.message_id,
                    content_type=message.content_type,
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    headers={
                        **(message.headers or {}),
                        ATTEMPT_HEADER: next_attempt,
                        "x-last-error": repr(exc)[:500],
                    },
                ),
                routing_key=retry_queue_name(queue, self._retry_delays[attempt]),
            )
            MESSAGES_CONSUMED.labels(self._service, envelope.type, "retry").inc()
            await message.ack()  # only after the retry copy is confirmed by the broker
        else:
            log.error(
                "message_dead_lettered",
                type=envelope.type,
                message_id=str(envelope.message_id),
                attempts=attempt + 1,
                error=repr(exc),
                retryable=retryable,
                exc_info=exc,
            )
            MESSAGES_CONSUMED.labels(self._service, envelope.type, "dead_letter").inc()
            await message.reject(requeue=False)

    async def replay_dead_letters(self, queue: str, limit: int = 1000) -> int:
        """Move messages from ``<queue>.dlq`` back to ``<queue>`` with a fresh retry budget."""
        if self._channel is None:
            raise RuntimeError("broker is not connected")
        dlq = await self._channel.get_queue(f"{queue}.dlq", ensure=False)
        moved = 0
        while moved < limit:
            message = await dlq.get(fail=False, no_ack=False)
            if message is None:
                break
            headers = {k: v for k, v in (message.headers or {}).items() if not k.startswith("x-")}
            await self._channel.default_exchange.publish(
                aio_pika.Message(
                    message.body,
                    message_id=message.message_id,
                    content_type=message.content_type,
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    headers=headers,
                ),
                routing_key=queue,
            )
            await message.ack()
            moved += 1
        return moved

    async def close(self) -> None:
        if self._connection is not None:
            await self._connection.close()
            self._connection = None
