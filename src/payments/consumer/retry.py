import sqlalchemy.exc

from payments.consumer.gateway import GatewayUnavailableError
from payments.consumer.webhook import WebhookDeliveryError

RETRYABLE: tuple[type[BaseException], ...] = (
    WebhookDeliveryError,
    GatewayUnavailableError,
    sqlalchemy.exc.OperationalError,
    sqlalchemy.exc.InterfaceError,
    ConnectionError,
    TimeoutError,
)


def retry_delay_ms(attempt: int, base_ms: int) -> int:
    return int(base_ms * 2 ** (attempt - 1))


def retry_queue_name(attempt: int) -> str:
    return f"payments.new.retry.{attempt}"


def is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, sqlalchemy.exc.DBAPIError) and exc.connection_invalidated:
        return True
    return isinstance(exc, RETRYABLE)
