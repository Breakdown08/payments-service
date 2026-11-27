import uuid
from typing import Protocol
from uuid import UUID

import httpx

from payments.domain import PaymentStatus
from payments.schemas import WebhookPayload

WEBHOOK_NAMESPACE: UUID = UUID("5f0b8c1e-6d3a-4c58-9d0e-7a2b4f6c8e10")


class WebhookDeliveryError(Exception):
    pass


class WebhookSender(Protocol):
    async def send(self, url: str, payload: WebhookPayload) -> None: ...


class HttpWebhookSender:
    def __init__(self, client: httpx.AsyncClient, timeout_s: float) -> None:
        self.client: httpx.AsyncClient = client
        self.timeout_s: float = timeout_s

    async def send(self, url: str, payload: WebhookPayload) -> None:
        try:
            response: httpx.Response = await self.client.post(
                url, json=payload.model_dump(mode="json"), timeout=self.timeout_s, follow_redirects=False
            )
        except httpx.HTTPError as exc:
            raise WebhookDeliveryError(f"{type(exc).__name__}: {exc}") from exc
        if not response.is_success:
            raise WebhookDeliveryError(f"webhook answered {response.status_code}")


def webhook_event_id(payment_id: UUID, status: PaymentStatus) -> UUID:
    return uuid.uuid5(WEBHOOK_NAMESPACE, f"{payment_id}:{status}")
