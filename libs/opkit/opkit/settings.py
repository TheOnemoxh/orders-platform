from pydantic_settings import BaseSettings, SettingsConfigDict


class ServiceSettings(BaseSettings):
    """Configuration every service shares. Each service subclasses it for its own knobs.

    Every field can be set with an environment variable of the same name in upper case
    (``DATABASE_URL``, ``RETRY_DELAYS='[0.5, 1, 2, 4]'`` ...). docs/configuration.md lists
    them all. The connection defaults only make sense on a developer machine.
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    service_name: str = "service"
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/postgres"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    otlp_endpoint: str | None = None
    """OTLP/HTTP collector base URL, e.g. ``http://jaeger:4318``. Unset: no export."""
    log_level: str = "INFO"
    log_json: bool = True
    access_log: bool = True
    """One structured log line per HTTP request (health and metrics probes excluded)."""
    outbox_poll_interval: float = 0.5
    outbox_batch_size: int = 100
    outbox_retention_hours: int = 72
    inbox_retention_days: int = 7
    """Must outlast any redelivery of a message, or a late duplicate would run twice."""
    prefetch: int = 16
    db_pool_size: int = 10
    retry_delays: tuple[float, ...] = (0.5, 1.0, 2.0, 4.0)
    """Seconds a failed message waits before each retry; then it goes to the DLQ."""
    admin_api_key: str | None = None
    """When set, admin routes require it in the ``X-Admin-Key`` header."""
    cors_origins: list[str] = []
    """Origins allowed to call the API from a browser. Empty: same-origin only."""
