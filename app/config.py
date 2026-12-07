from functools import lru_cache

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://payments:payments@localhost:5432/payments"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    # Required by the API (checked in create_app): no default, so it never runs with a known key.
    api_key: SecretStr | None = None

    # Outbox relay
    outbox_poll_interval: float = Field(default=0.5, gt=0)  # seconds to sleep when nothing to send
    outbox_batch_size: int = Field(default=100, gt=0)

    # Payment gateway emulation
    gateway_min_delay: float = Field(default=2.0, ge=0)
    gateway_max_delay: float = Field(default=5.0, ge=0)
    gateway_success_rate: float = Field(default=0.9, ge=0, le=1)

    # Consumer
    consumer_prefetch: int = Field(default=10, gt=0)  # messages processed concurrently
    max_attempts: int = Field(default=3, ge=1)  # after the last failed attempt -> DLQ
    retry_base_delay: float = Field(default=2.0, gt=0)  # delay before retry N: base * 2^(N-1)
    webhook_timeout: float = Field(default=5.0, gt=0)


@lru_cache
def get_settings() -> Settings:
    return Settings()
