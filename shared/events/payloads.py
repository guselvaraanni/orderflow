from decimal import Decimal
from typing import Annotated, Literal, Self, TypeVar

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from shared.events.envelope import EventEnvelope, InvalidEventError

MAX_BIGINT = 2**63 - 1
SUPPORTED_VERSION = 1

Id = Annotated[int, Field(gt=0, le=MAX_BIGINT)]
Amount = Annotated[Decimal, Field(gt=0, max_digits=12, decimal_places=2)]
PayloadT = TypeVar("PayloadT", bound=BaseModel)


class Payload(BaseModel):
    # Ignore unknown fields so producers can add optional data later.
    model_config = ConfigDict(extra="ignore")


class OrderItemPayload(Payload):
    product_id: Id
    quantity: int = Field(gt=0, le=10_000)
    unit_price: Amount


class OrderCreatedPayload(Payload):
    order_id: Id
    customer_id: Id
    total_amount: Amount
    items: list[OrderItemPayload] = Field(min_length=1, max_length=100)

    @model_validator(mode="after")
    def unique_products(self) -> Self:
        product_ids = [item.product_id for item in self.items]
        if len(product_ids) != len(set(product_ids)):
            raise ValueError("duplicate product_id in items")
        return self


class ReservedItemPayload(Payload):
    product_id: Id
    quantity: int = Field(gt=0)


class InventoryReservedPayload(Payload):
    order_id: Id
    customer_id: Id
    total_amount: Amount
    reservation_ids: list[Id]
    items: list[ReservedItemPayload] = Field(min_length=1)


class RejectedItemPayload(Payload):
    product_id: Id
    requested_quantity: int = Field(gt=0)
    available_quantity: int = Field(ge=0)


class InventoryRejectedPayload(Payload):
    order_id: Id
    customer_id: Id
    reason: str
    items: list[RejectedItemPayload] = Field(min_length=1)


class PaymentCompletedPayload(Payload):
    order_id: Id
    customer_id: Id
    payment_id: Id
    amount: Amount
    status: Literal["COMPLETED"] = "COMPLETED"


class OrderConfirmedPayload(Payload):
    order_id: Id
    customer_id: Id
    status: Literal["CONFIRMED"] = "CONFIRMED"


class OrderCancelledPayload(Payload):
    order_id: Id
    customer_id: Id
    status: Literal["CANCELLED"] = "CANCELLED"
    reason: str


class InventoryReleasePayload(Payload):
    order_id: Id
    reason: str


class PaymentFailedPayload(Payload):
    order_id: Id
    customer_id: Id
    payment_id: Id
    amount: Amount
    status: Literal["FAILED"] = "FAILED"
    reason: str


def build_event(event_type: str, payload: BaseModel) -> EventEnvelope:
    return EventEnvelope(event_type=event_type, payload=payload.model_dump(mode="json"))


def parse_payload(
    event: EventEnvelope, expected_type: str, model: type[PayloadT]
) -> PayloadT:
    if event.event_type != expected_type:
        raise InvalidEventError(
            f"Expected event type {expected_type}, got {event.event_type}"
        )
    if event.event_version != SUPPORTED_VERSION:
        raise InvalidEventError(f"Unsupported event version {event.event_version}")
    try:
        return model.model_validate(event.payload)
    except ValidationError as exc:
        raise InvalidEventError(
            f"Invalid {expected_type} payload: {exc.error_count()} error(s)"
        ) from exc
