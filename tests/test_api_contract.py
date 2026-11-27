"""HTTP contract: auth, headers, validation, amount round trip, 404."""

from decimal import Decimal
from uuid import uuid4

import httpx
import pytest

from tests.support import API_KEY_HEADER, SessionFactory, post_body, scalar

AUTH_FAILURE: dict[str, str] = {"detail": "Invalid or missing API key"}
OK_HEADERS: dict[str, str] = {**API_KEY_HEADER, "Idempotency-Key": "k-1", "Content-Type": "application/json"}
NO_KEY: dict[str, str] = {}
WRONG_KEY: dict[str, str] = {"X-API-Key": "wrong"}


@pytest.mark.parametrize("method", ["POST", "GET"])
@pytest.mark.parametrize("auth", [NO_KEY, WRONG_KEY], ids=["missing-key", "wrong-key"])
async def test_t14_requests_without_valid_api_key_get_401(
    plain_client: httpx.AsyncClient, method: str, auth: dict[str, str]
) -> None:
    response: httpx.Response = await plain_client.request(
        method,
        f"/api/v1/payments/{uuid4()}" if method == "GET" else "/api/v1/payments",
        headers={**auth, "Idempotency-Key": "k-1", "Content-Type": "application/json"},
        content=post_body() if method == "POST" else None,
    )

    assert response.status_code == 401
    assert response.json() == AUTH_FAILURE


@pytest.mark.parametrize(
    ("headers", "content", "expected"),
    [
        ({**API_KEY_HEADER}, post_body(), 400),
        ({**API_KEY_HEADER, "Idempotency-Key": "k" * 256}, post_body(), 400),
        ({**API_KEY_HEADER}, "not json at all", 400),
        ({}, "", 401),
        ({"Idempotency-Key": "k-1"}, "not json at all", 401),
    ],
    ids=[
        "no-idem-key",
        "key-256-chars",
        "no-idem-key-and-bad-body",
        "no-api-key-empty-body",
        "no-api-key-bad-body",
    ],
)
async def test_t14_check_order_is_401_then_400_then_422(
    plain_client: httpx.AsyncClient, headers: dict[str, str], content: str, expected: int
) -> None:
    response: httpx.Response = await plain_client.post(
        "/api/v1/payments", headers={**headers, "Content-Type": "application/json"}, content=content
    )

    assert response.status_code == expected


@pytest.mark.parametrize(
    "body",
    [
        post_body(currency="GBP"),
        post_body(currency="rub"),
        post_body('"0"'),
        post_body('"-1.00"'),
        post_body('"1.005"'),
        post_body('"abc"'),
        post_body('"1e2"'),
        post_body('"NaN"'),
        post_body('"99999999999999.99"'),
        post_body("1.005"),
        post_body("0"),
        post_body("99999999999999.99"),
        post_body(metadata=[1]),
        post_body(webhook_url="ftp://x"),
        post_body(foo=1),
        post_body(omit="description"),
    ],
    ids=[
        "currency-GBP", "currency-lowercase", "amount-zero", "amount-negative", "amount-3-decimals",
        "amount-text", "amount-exponent", "amount-NaN", "amount-14-digits", "number-3-decimals",
        "number-zero", "number-14-digits", "metadata-array", "webhook-ftp", "extra-field", "no-description",
    ],
)  # fmt: skip
async def test_t15_invalid_body_is_422(plain_client: httpx.AsyncClient, body: str) -> None:
    response: httpx.Response = await plain_client.post("/api/v1/payments", headers=OK_HEADERS, content=body)

    assert response.status_code == 422


async def test_t16_malformed_payment_id_is_422(plain_client: httpx.AsyncClient) -> None:
    response: httpx.Response = await plain_client.get("/api/v1/payments/not-a-uuid", headers=API_KEY_HEADER)

    assert response.status_code == 422


@pytest.mark.integration
@pytest.mark.parametrize(
    ("amount_json", "expected"),
    [
        ('"9999999999999.99"', "9999999999999.99"),
        ("9999999999999.99", "9999999999999.99"),
        ("0.1", "0.10"),
        ('"100.5"', "100.50"),
    ],
)
async def test_t15_amount_round_trips_exactly(
    client: httpx.AsyncClient, session_factory: SessionFactory, amount_json: str, expected: str
) -> None:
    created: httpx.Response = await client.post(
        "/api/v1/payments", headers=OK_HEADERS, content=post_body(amount_json)
    )
    assert created.status_code == 202
    payment_id: str = created.json()["payment_id"]

    fetched: httpx.Response = await client.get(f"/api/v1/payments/{payment_id}", headers=API_KEY_HEADER)

    assert fetched.status_code == 200
    assert fetched.json()["amount"] == expected
    assert await scalar(session_factory, "SELECT amount FROM payments") == Decimal(expected)


@pytest.mark.integration
async def test_t16_unknown_payment_is_404(client: httpx.AsyncClient) -> None:
    response: httpx.Response = await client.get(f"/api/v1/payments/{uuid4()}", headers=API_KEY_HEADER)

    assert response.status_code == 404
    assert response.json()["detail"] == "Payment not found"
