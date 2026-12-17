from opkit.settings import ServiceSettings


class Settings(ServiceSettings):
    service_name: str = "payment-service"
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/payments"
    max_charge_cents: int = 500_000
    """The simulated card limit: larger charges are declined (USD 5,000 by default)."""
