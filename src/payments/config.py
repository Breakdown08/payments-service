from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings

DEFAULT_DATABASE_URL: str = "postgresql+asyncpg://payments:payments@localhost:5432/payments"


class Settings(BaseSettings):
    database_url: str = DEFAULT_DATABASE_URL
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    api_key: SecretStr
    db_pool_size: int = 20
    consumer_prefetch: int = Field(default=16, ge=1)
    max_attempts: int = Field(default=3, ge=1)
    retry_base_delay_ms: int = Field(default=1000, ge=1)
    webhook_timeout_s: float = 5.0
    gateway_min_delay_s: float = 2.0
    gateway_max_delay_s: float = 5.0
    gateway_success_rate: float = Field(default=0.9, ge=0, le=1)
    gateway_seed: int | None = None
    relay_poll_interval_s: float = 0.5
    relay_batch_size: int = 100
