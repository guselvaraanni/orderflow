from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query
from sqlalchemy.orm import Session

from app.database import get_db
from app.models import PaymentStatus
from app.schemas.payment import MAX_BIGINT, PaymentListResponse, PaymentResponse
from app.services import payment_service

router = APIRouter(prefix="/api/v1/payments", tags=["payments"])

DbSession = Annotated[Session, Depends(get_db)]


@router.get("", response_model=PaymentListResponse)
def list_payments(
    db: DbSession,
    status: PaymentStatus | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0, le=MAX_BIGINT)] = 0,
) -> PaymentListResponse:
    payments, total = payment_service.list_payments(db, status, limit, offset)
    return PaymentListResponse(
        items=[PaymentResponse.model_validate(payment) for payment in payments],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/{order_id}", response_model=PaymentResponse)
def get_payment(
    order_id: Annotated[int, Path(gt=0, le=MAX_BIGINT)], db: DbSession
) -> PaymentResponse:
    return PaymentResponse.model_validate(payment_service.get_payment(db, order_id))
