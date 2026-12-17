from opkit.settings import ServiceSettings


class Settings(ServiceSettings):
    service_name: str = "notification-service"
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/notifications"
