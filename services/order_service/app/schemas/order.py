from datetime import datetime
from decimal import Decimal
from typing import Annotated, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.models import OrderStatus

MAX_BIGINT = 2**63 - 1
MAX_AMOUNT = Decimal("9999999999.99")

PositiveId = Annotated[int, Field(gt=0, le=MAX_BIGINT)]


class OrderItemCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    product_id: PositiveId
    quantity: int = Field(gt=0, le=10_000)
    unit_price: Decimal = Field(gt=0, max_digits=12, decimal_places=2)


class OrderCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    customer_id: PositiveId
    items: list[OrderItemCreate] = Field(min_length=1, max_length=100)

    @model_validator(mode="after")
    def validate_items(self) -> Self:
        product_ids = [item.product_id for item in self.items]
        if len(product_ids) != len(set(product_ids)):
            raise ValueError("each product_id may appear only once per order")

        total = sum(
            (item.unit_price * item.quantity for item in self.items), Decimal(0)
        )
        if total > MAX_AMOUNT:
            raise ValueError(f"order total must not exceed {MAX_AMOUNT}")
        return self


class OrderItemResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    product_id: int
    quantity: int
    unit_price: Decimal


class OrderResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    customer_id: int
    status: OrderStatus
    total_amount: Decimal
    items: list[OrderItemResponse]
    created_at: datetime
    updated_at: datetime


class OrderListResponse(BaseModel):
    items: list[OrderResponse]
    total: int
    limit: int
    offset: int


class OrderStatusResponse(BaseModel):
    order_id: int
    status: OrderStatus
    updated_at: datetime
