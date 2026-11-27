import hmac
import re
from collections.abc import Callable, Coroutine
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response, status
from fastapi.routing import APIRoute
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments import service
from payments.config import Settings
from payments.schemas import PaymentAccepted, PaymentCreate, PaymentRead

IDEMPOTENCY_KEY_FORMAT: re.Pattern[str] = re.compile(r"^[\x21-\x7e]{1,255}$")


def require_api_key(request: Request, x_api_key: Annotated[str | None, Header()] = None) -> None:
    settings: Settings = request.app.state.settings
    expected: bytes = settings.api_key.get_secret_value().encode()
    if x_api_key is None or not hmac.compare_digest(x_api_key.encode(), expected):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Invalid or missing API key")


def require_idempotency_key(idempotency_key: Annotated[str | None, Header()] = None) -> str:
    if idempotency_key is None or not IDEMPOTENCY_KEY_FORMAT.fullmatch(idempotency_key):
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            "Idempotency-Key header is required: 1-255 visible ASCII characters",
        )
    return idempotency_key


def get_session_factory(request: Request) -> async_sessionmaker[AsyncSession]:
    factory: async_sessionmaker[AsyncSession] = request.app.state.session_factory
    return factory


class CheckedRoute(APIRoute):
    """Runs the header checks before the body is parsed.

    FastAPI reads the body before it solves dependencies, so a malformed body would answer 422 ahead of
    a missing key. The dependencies stay declared for the OpenAPI schema; the checks are cheap, so they
    run twice.
    """

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        original: Callable[[Request], Coroutine[Any, Any, Response]] = super().get_route_handler()

        async def handler(request: Request) -> Response:
            require_api_key(request, request.headers.get("x-api-key"))
            if request.method == "POST":
                require_idempotency_key(request.headers.get("idempotency-key"))
            return await original(request)

        return handler


router: APIRouter = APIRouter(
    prefix="/api/v1", dependencies=[Depends(require_api_key)], route_class=CheckedRoute
)


@router.post("/payments", status_code=status.HTTP_202_ACCEPTED, response_model=PaymentAccepted)
async def create_payment(
    data: PaymentCreate,
    response: Response,
    idempotency_key: Annotated[str, Depends(require_idempotency_key)],
    session_factory: Annotated[async_sessionmaker[AsyncSession], Depends(get_session_factory)],
) -> PaymentAccepted:
    try:
        result: service.CreatePaymentResult = await service.create_payment(
            session_factory, data, idempotency_key
        )
    except service.IdempotencyConflictError:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            {
                "code": "idempotency_key_reused",
                "message": "Idempotency-Key was already used with a different request body",
            },
        ) from None
    response.headers["Location"] = f"/api/v1/payments/{result.payment_id}"
    return PaymentAccepted(payment_id=result.payment_id, status=result.status, created_at=result.created_at)


@router.get("/payments/{payment_id}", response_model=PaymentRead)
async def read_payment(
    payment_id: UUID,
    session_factory: Annotated[async_sessionmaker[AsyncSession], Depends(get_session_factory)],
) -> PaymentRead:
    payment: PaymentRead | None = await service.get_payment(session_factory, payment_id)
    if payment is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Payment not found")
    return payment
