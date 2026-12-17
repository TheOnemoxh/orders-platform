from opkit.settings import ServiceSettings


class Settings(ServiceSettings):
    service_name: str = "shipping-service"
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/shipping"
    unsupported_countries: str = "AQ,KP,IR"
    """ISO country codes the simulated carriers refuse (Antarctica makes a nice demo)."""

    @property
    def unsupported(self) -> frozenset[str]:
        return frozenset(c.strip().upper() for c in self.unsupported_countries.split(",") if c)
