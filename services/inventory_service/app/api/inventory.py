from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Query, status
from sqlalchemy.orm import Session

from app.database import get_db
from app.schemas.inventory import (
    MAX_BIGINT,
    InventoryResponse,
    ProductCreate,
    ProductListResponse,
    ProductResponse,
    ReservationResponse,
    StockAddition,
)
from app.services import product_service, reservation_service

router = APIRouter(prefix="/api/v1")

DbSession = Annotated[Session, Depends(get_db)]
PathId = Annotated[int, Path(gt=0, le=MAX_BIGINT)]


@router.post(
    "/products",
    response_model=ProductResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["products"],
)
def create_product(payload: ProductCreate, db: DbSession) -> ProductResponse:
    return ProductResponse.model_validate(product_service.create_product(db, payload))


@router.get("/products", response_model=ProductListResponse, tags=["products"])
def list_products(
    db: DbSession,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0, le=MAX_BIGINT)] = 0,
) -> ProductListResponse:
    products, total = product_service.list_products(db, limit, offset)
    return ProductListResponse(
        items=[ProductResponse.model_validate(product) for product in products],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get(
    "/products/{product_id}", response_model=ProductResponse, tags=["products"]
)
def get_product(product_id: PathId, db: DbSession) -> ProductResponse:
    return ProductResponse.model_validate(product_service.get_product(db, product_id))


@router.get(
    "/inventory/{product_id}", response_model=InventoryResponse, tags=["inventory"]
)
def get_inventory(product_id: PathId, db: DbSession) -> InventoryResponse:
    return InventoryResponse.model_validate(
        product_service.get_inventory(db, product_id)
    )


@router.post(
    "/inventory/{product_id}/stock",
    response_model=InventoryResponse,
    tags=["inventory"],
)
def add_stock(
    product_id: PathId, payload: StockAddition, db: DbSession
) -> InventoryResponse:
    return InventoryResponse.model_validate(
        product_service.add_stock(db, product_id, payload.quantity)
    )


@router.get(
    "/reservations/{order_id}",
    response_model=list[ReservationResponse],
    tags=["inventory"],
)
def get_reservations(order_id: PathId, db: DbSession) -> list[ReservationResponse]:
    rows = reservation_service.get_reservations(db, order_id)
    if not rows:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No reservations found for order {order_id}",
        )
    return [ReservationResponse.model_validate(row) for row in rows]
