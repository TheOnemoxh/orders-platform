from typing import Self

from pydantic import model_validator

from opkit.settings import ServiceSettings


class Settings(ServiceSettings):
    service_name: str = "order-service"
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/orders"
    step_timeout_seconds: float = 10.0
    """How long the orchestrator waits for a participant before it compensates."""
    max_compensation_attempts: int = 5
    """Compensations are re-sent on timeout; after this many tries a human must look."""
    compensation_retry_seconds: tuple[float, ...] = (30.0, 120.0, 600.0, 3600.0)
    """Wait after each re-send of a compensation (exponential back-off; the last repeats)."""
    sweeper_interval_seconds: float = 1.0
    order_retention_days: int | None = None
    """Delete finished orders (and their saga log) older than this. Unset: keep forever."""
    max_sse_clients: int = 200
    """Live dashboard connections this process accepts; more get HTTP 503."""

    @model_validator(mode="after")
    def timeout_outlasts_retries(self) -> Self:
        # A participant retries a failing message for sum(retry_delays) seconds. Giving up
        # on the step earlier only produces compensations for work that was about to work.
        retries = sum(self.retry_delays)
        if self.step_timeout_seconds <= retries:
            raise ValueError(
                f"step_timeout_seconds ({self.step_timeout_seconds}) must be longer than the "
                f"participants' total retry time, sum(retry_delays) = {retries}"
            )
        if self.max_compensation_attempts < 1:
            raise ValueError("max_compensation_attempts must be at least 1")
        return self
