"""End to end against the running compose stack: docker compose --profile e2e up -d --build --wait."""

import asyncio
import os
import time

import httpx
import pytest

pytestmark: pytest.MarkDecorator = pytest.mark.e2e

API: str = os.environ.get("API_BASE_URL", "http://localhost:8000")
SINK: str = os.environ.get("SINK_BASE_URL", "http://localhost:8080")
KEY: str = os.environ.get("API_KEY", "dev-api-key")


async def test_t17_payment_travels_through_the_stack_to_the_sink() -> None:
    headers: dict[str, str] = {"X-API-Key": KEY, "Idempotency-Key": f"e2e-{time.time_ns()}"}
    body: dict[str, object] = {
        "amount": "123.45",
        "currency": "RUB",
        "description": "e2e",
        "webhook_url": "http://webhook-sink:8080/webhook",
    }
    client: httpx.AsyncClient
    async with httpx.AsyncClient(timeout=10) as client:
        created: httpx.Response = await client.post(f"{API}/api/v1/payments", headers=headers, json=body)
        assert created.status_code == 202
        payment_id: str = created.json()["payment_id"]

        deadline: float = time.monotonic() + 30
        hits: list[dict[str, object]] = []
        while not hits and time.monotonic() < deadline:
            deliveries: list[dict[str, object]] = (await client.get(f"{SINK}/deliveries")).json()
            hits = [d for d in deliveries if d["payment_id"] == payment_id and d["response_status"] == 200]
            if not hits:
                await asyncio.sleep(0.5)
        assert hits, "no successful webhook delivery within 30 s"
        assert hits[0]["status"] in ("succeeded", "failed")
        assert hits[0]["amount"] == "123.45"

        fetched: httpx.Response = await client.get(
            f"{API}/api/v1/payments/{payment_id}", headers={"X-API-Key": KEY}
        )
        assert fetched.json()["status"] == hits[0]["status"]
        assert fetched.json()["webhook_delivered_at"] is not None
