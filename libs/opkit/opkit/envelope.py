"""The message contract shared by all services.

Every message on the bus is an :class:`Envelope`. Commands ask one service to do
something (``cmd.payment.charge``); events state that something happened
(``evt.payment.charged``). The routing key is derived from the kind and the type, so
a consumer can bind to ``cmd.payment.*`` or ``evt.order.*`` without extra metadata.
"""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field


class Kind(StrEnum):
    COMMAND = "cmd"
    EVENT = "evt"


class Envelope(BaseModel):
    model_config = ConfigDict(frozen=True)

    message_id: UUID = Field(default_factory=uuid4)
    schema_version: int = 1
    """Bumped on a breaking payload change, so consumers can tell old messages apart."""
    kind: Kind
    type: str = Field(pattern=r"^[a-z]+\.[a-z_]+$")
    correlation_id: UUID
    """The saga (order) this message belongs to. Used for tracing and log correlation."""
    causation_id: UUID | None = None
    """The message that caused this one, so a whole conversation can be reconstructed."""
    source: str
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    payload: dict[str, Any] = Field(default_factory=dict)
    trace: dict[str, str] = Field(default_factory=dict)
    """W3C trace context (``traceparent``), so a trace spans every hop of the saga."""

    @property
    def routing_key(self) -> str:
        return f"{self.kind.value}.{self.type}"

    def reply(self, kind: Kind, type_: str, source: str, payload: dict[str, Any]) -> Envelope:
        """Build a message caused by this one, keeping the correlation chain intact."""
        return Envelope(
            kind=kind,
            type=type_,
            correlation_id=self.correlation_id,
            causation_id=self.message_id,
            source=source,
            payload=payload,
        )

    def to_bytes(self) -> bytes:
        return self.model_dump_json().encode()

    @classmethod
    def from_bytes(cls, raw: bytes) -> Envelope:
        return cls.model_validate_json(raw)


def command(type_: str, correlation_id: UUID, source: str, payload: dict[str, Any]) -> Envelope:
    return Envelope(
        kind=Kind.COMMAND, type=type_, correlation_id=correlation_id, source=source, payload=payload
    )


def event(type_: str, correlation_id: UUID, source: str, payload: dict[str, Any]) -> Envelope:
    return Envelope(
        kind=Kind.EVENT, type=type_, correlation_id=correlation_id, source=source, payload=payload
    )
