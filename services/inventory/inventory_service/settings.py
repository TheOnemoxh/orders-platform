from opkit.settings import ServiceSettings


class Settings(ServiceSettings):
    service_name: str = "inventory-service"
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/inventory"
    occ_max_retries: int = 10
    """Optimistic-locking retries per item before the whole message is retried later."""
