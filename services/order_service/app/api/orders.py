from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query, status
from sqlalchemy.orm import Session

from app.database import get_db
from app.schemas.order import (
    MAX_BIGINT,
    OrderCreate,
    OrderListResponse,
    OrderResponse,
    OrderStatusResponse,
)
from app.services import order_service

router = APIRouter(prefix="/api/v1/orders", tags=["orders"])

DbSession = Annotated[Session, Depends(get_db)]
OrderId = Annotated[int, Path(gt=0, le=MAX_BIGINT)]


@router.post("", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
def create_order(payload: OrderCreate, db: DbSession) -> OrderResponse:
    # The outbox publisher sends orders.created after this commit.
    order = order_service.create_order(db, payload)
    return OrderResponse.model_validate(order)


@router.get("", response_model=OrderListResponse)
def list_orders(
    db: DbSession,
    customer_id: Annotated[int | None, Query(gt=0, le=MAX_BIGINT)] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0, le=MAX_BIGINT)] = 0,
) -> OrderListResponse:
    orders, total = order_service.list_orders(db, customer_id, limit, offset)
    return OrderListResponse(
        items=[OrderResponse.model_validate(order) for order in orders],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/{order_id}", response_model=OrderResponse)
def get_order(order_id: OrderId, db: DbSession) -> OrderResponse:
    return OrderResponse.model_validate(order_service.get_order(db, order_id))


@router.get("/{order_id}/status", response_model=OrderStatusResponse)
def get_order_status(order_id: OrderId, db: DbSession) -> OrderStatusResponse:
    order = order_service.get_order(db, order_id)
    return OrderStatusResponse(
        order_id=order.id,
        status=order.status,
        updated_at=order.updated_at,
    )
