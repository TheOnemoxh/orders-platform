from opkit.settings import ServiceSettings


class Settings(ServiceSettings):
    service_name: str = "order-service"
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/orders"
    step_timeout_seconds: float = 10.0
    """How long the orchestrator waits for a participant before it compensates."""
    max_compensation_attempts: int = 5
    """Compensations are re-sent on timeout; after this many tries a human must look."""
    sweeper_interval_seconds: float = 1.0
