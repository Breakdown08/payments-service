"""Idempotency of POST /api/v1/payments, through the ASGI app on a real database."""

import asyncio
from decimal import Decimal

import httpx
import pytest

from tests.support import API_KEY_HEADER, SessionFactory, count_rows, post_body, scalar

pytestmark: pytest.MarkDecorator = pytest.mark.integration


def headers(key: str) -> dict[str, str]:
    return {**API_KEY_HEADER, "Idempotency-Key": key, "Content-Type": "application/json"}


@pytest.mark.parametrize(
    ("first_amount", "second_amount"),
    [('"100.00"', '"100.00"'), ('"100.5"', '"100.50"')],
    ids=["identical-body", "same-amount-different-spelling"],
)
async def test_t5_repeat_with_same_key_returns_same_payment(
    client: httpx.AsyncClient, session_factory: SessionFactory, first_amount: str, second_amount: str
) -> None:
    first: httpx.Response = await client.post(
        "/api/v1/payments", headers=headers("k-same"), content=post_body(first_amount)
    )
    second: httpx.Response = await client.post(
        "/api/v1/payments", headers=headers("k-same"), content=post_body(second_amount)
    )

    assert (first.status_code, second.status_code) == (202, 202)
    assert first.json()["payment_id"] == second.json()["payment_id"]
    assert await count_rows(session_factory, "payments") == 1
    assert await count_rows(session_factory, "outbox") == 1


async def test_t6_same_key_different_body_is_rejected_and_changes_nothing(
    client: httpx.AsyncClient, session_factory: SessionFactory
) -> None:
    first: httpx.Response = await client.post(
        "/api/v1/payments", headers=headers("k-diff"), content=post_body('"100.00"')
    )
    second: httpx.Response = await client.post(
        "/api/v1/payments", headers=headers("k-diff"), content=post_body('"200.00"')
    )

    assert first.status_code == 202
    assert second.status_code == 422
    assert second.json()["detail"]["code"] == "idempotency_key_reused"
    assert await count_rows(session_factory, "payments") == 1
    assert await count_rows(session_factory, "outbox") == 1
    assert await scalar(session_factory, "SELECT amount FROM payments") == Decimal("100.00")


async def test_t7_fifty_concurrent_requests_with_one_key_create_one_payment(
    client: httpx.AsyncClient, session_factory: SessionFactory
) -> None:
    responses: list[httpx.Response] = await asyncio.gather(
        *[client.post("/api/v1/payments", headers=headers("k-race"), content=post_body()) for _ in range(50)]
    )

    assert [r.status_code for r in responses] == [202] * 50
    assert len({r.json()["payment_id"] for r in responses}) == 1
    assert await count_rows(session_factory, "payments") == 1
    assert await count_rows(session_factory, "outbox") == 1
