import logging
import os
import random
from datetime import UTC, datetime
from typing import Any

from fastapi import FastAPI, Request, Response

from payments.logging import log_event

logger: logging.Logger = logging.getLogger(__name__)


def create_app(fail_rate: float = 0.0, seed: int | None = None) -> FastAPI:
    """Receiver of webhooks for e2e and load runs: fails a share of requests, remembers every attempt."""
    rng: random.Random = random.Random(seed)
    deliveries: list[dict[str, Any]] = []
    app: FastAPI = FastAPI(title="webhook-sink")

    @app.post("/webhook")
    async def webhook(request: Request, response: Response) -> dict[str, str]:
        body: dict[str, Any] = await request.json()
        failed: bool = rng.random() < fail_rate
        response_status: int = 500 if failed else 200
        deliveries.append(
            {
                "payment_id": body.get("payment_id"),
                "event_id": body.get("event_id"),
                "status": body.get("status"),
                "amount": body.get("amount"),
                "response_status": response_status,
                "received_at": datetime.now(UTC).isoformat(),
            }
        )
        log_event(logger, "webhook_received", **deliveries[-1])
        response.status_code = response_status
        return {"result": "error" if failed else "ok"}

    @app.get("/deliveries")
    async def list_deliveries() -> list[dict[str, Any]]:
        return deliveries

    return app


def app_from_env() -> FastAPI:
    seed: str | None = os.environ.get("SINK_SEED")
    return create_app(
        fail_rate=float(os.environ.get("SINK_FAIL_RATE", "0")), seed=int(seed) if seed else None
    )
