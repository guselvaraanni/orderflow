import logging
from datetime import UTC, datetime
from threading import Lock
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import get_settings
from app.models import Order, OutboxEvent
from shared.events.envelope import EventEnvelope
from shared.events.payloads import OrderCreatedPayload, OrderItemPayload, build_event
from shared.events.producer import DeliveryInfo, EventProducer, PublishError
from shared.events.topics import ORDERS_CREATED

logger = logging.getLogger(__name__)


class Publisher(Protocol):
    def publish(self, topic: str, event: EventEnvelope, key: str | int) -> DeliveryInfo:
        ...


class OrderPublishError(Exception):
    def __init__(self, order_id: int) -> None:
        super().__init__(
            f"Order {order_id} was saved, but its {ORDERS_CREATED} event "
            "could not be published"
        )
        self.order_id = order_id


_producer: EventProducer | None = None
_lock = Lock()


def get_publisher() -> Publisher:
    global _producer
    with _lock:
        if _producer is None:
            _producer = EventProducer(
                get_settings().kafka_bootstrap_servers, client_id="order-service"
            )
        return _producer


def close_publisher() -> None:
    global _producer
    with _lock:
        if _producer is not None:
            _producer.close()
            _producer = None


def build_order_created(order: Order) -> EventEnvelope:
    return build_event(
        ORDERS_CREATED,
        OrderCreatedPayload(
            order_id=order.id,
            customer_id=order.customer_id,
            total_amount=order.total_amount,
            items=[
                OrderItemPayload(
                    product_id=item.product_id,
                    quantity=item.quantity,
                    unit_price=item.unit_price,
                )
                for item in order.items
            ],
        ),
    )


def publish_order_created(publisher: Publisher, db: Session, order: Order) -> None:
    # The event was stored with the order. Publishing still happens here in
    # Phase 7.1. A later publisher will send any row left unpublished.
    row = db.scalar(
        select(OutboxEvent).where(
            OutboxEvent.event_type == ORDERS_CREATED,
            OutboxEvent.message_key == str(order.id),
        )
    )
    if row is None:
        raise OrderPublishError(order.id)

    event = EventEnvelope.model_validate(row.payload)
    try:
        publisher.publish(ORDERS_CREATED, event, key=order.id)
    except PublishError as exc:
        logger.error("Could not publish order id=%s: %s", order.id, exc)
        raise OrderPublishError(order.id) from exc

    row.published_at = datetime.now(UTC)
    db.commit()
