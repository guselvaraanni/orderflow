from threading import Lock
from typing import Protocol

from app.config import get_settings
from app.models import Order
from shared.events.envelope import EventEnvelope
from shared.events.payloads import OrderCreatedPayload, OrderItemPayload, build_event
from shared.events.producer import DeliveryInfo, EventProducer
from shared.events.topics import ORDERS_CREATED


class Publisher(Protocol):
    def publish(self, topic: str, event: EventEnvelope, key: str | int) -> DeliveryInfo:
        ...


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
