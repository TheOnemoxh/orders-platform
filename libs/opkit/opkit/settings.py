from pydantic_settings import BaseSettings, SettingsConfigDict


class ServiceSettings(BaseSettings):
    """Configuration every service shares. Each service subclasses it for its own knobs."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    service_name: str = "service"
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/postgres"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    otlp_endpoint: str | None = None
    """OTLP/HTTP collector base URL, e.g. ``http://jaeger:4318``. Unset: no export."""
    log_level: str = "INFO"
    log_json: bool = True
    outbox_poll_interval: float = 0.5
    outbox_batch_size: int = 100
    outbox_retention_hours: int = 72
    prefetch: int = 16
    db_pool_size: int = 10
