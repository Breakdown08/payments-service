"""Load profile: 90% unique Idempotency-Keys, 10% shared by five consecutive requests.

Env: API_KEY, LOADTEST_RUN_ID, LOADTEST_KEYS_FILE (JSONL, one line per response), LOADTEST_WEBHOOK_URL.
"""

import itertools
import json
import os
import uuid
from collections.abc import Callable, Iterator
from typing import Any, TextIO

from locust import HttpUser, User, between, task
from locust.clients import ResponseContextManager

API_KEY: str = os.environ.get("API_KEY", "dev-api-key")
RUN_ID: str = os.environ.get("LOADTEST_RUN_ID", "local")
KEYS_FILE: str = os.environ.get("LOADTEST_KEYS_FILE", "keys.jsonl")
WEBHOOK_URL: str = os.environ.get("LOADTEST_WEBHOOK_URL", "http://webhook-sink:8080/webhook")
DUPLICATES_PER_KEY: int = 5

counter: Iterator[int] = itertools.count()


def body_for(key: str) -> dict[str, Any]:
    """The body is a pure function of the key, so repeats of a key are identical requests."""
    cents: int = int(uuid.uuid5(uuid.NAMESPACE_OID, key).int % 100_000) + 100
    return {
        "amount": f"{cents // 100}.{cents % 100:02d}",
        "currency": "RUB",
        "description": f"load {key}",
        "metadata": {"run_id": RUN_ID},
        "webhook_url": WEBHOOK_URL,
    }


class PaymentUser(HttpUser):
    abstract: bool = True
    wait_time: Callable[[User], float] = between(0.1, 0.5)  # type: ignore[assignment]

    def post_payment(self, key: str) -> None:
        response: ResponseContextManager
        keys_file: TextIO
        with self.client.post(
            "/api/v1/payments",
            json=body_for(key),
            headers={"X-API-Key": API_KEY, "Idempotency-Key": key},
            catch_response=True,
        ) as response:
            payment_id: str | None = None
            if response.status_code == 202:
                payment_id = response.json()["payment_id"]
                response.success()  # type: ignore[no-untyped-call]
            else:
                response.failure(f"unexpected status {response.status_code}")  # type: ignore[no-untyped-call]
            with open(KEYS_FILE, "a") as keys_file:
                keys_file.write(
                    json.dumps({"key": key, "status_code": response.status_code, "payment_id": payment_id})
                    + "\n"
                )


class UniqueKeyUser(PaymentUser):
    weight: float = 9

    @task
    def create_unique(self) -> None:
        self.post_payment(f"{RUN_ID}-u-{uuid.uuid4()}")


class DuplicateKeyUser(PaymentUser):
    weight: float = 1

    @task
    def create_shared(self) -> None:
        self.post_payment(f"{RUN_ID}-d-{next(counter) // DUPLICATES_PER_KEY}")
