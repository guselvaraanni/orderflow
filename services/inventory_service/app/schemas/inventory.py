from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field

MAX_BIGINT = 2**63 - 1
MAX_STOCK = 1_000_000


class ProductCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    sku: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=200)
    initial_quantity: int = Field(default=0, ge=0, le=MAX_STOCK)


class StockAddition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    quantity: int = Field(gt=0, le=MAX_STOCK)


class InventoryResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    product_id: int
    available_quantity: int
    reserved_quantity: int
    updated_at: datetime


class ProductResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    sku: str
    name: str
    created_at: datetime
    inventory: InventoryResponse


class ProductListResponse(BaseModel):
    items: list[ProductResponse]
    total: int
    limit: int
    offset: int


class ReservationResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    order_id: int
    product_id: int
    quantity: int
    status: str
    rejection_reason: str | None
    created_at: datetime
