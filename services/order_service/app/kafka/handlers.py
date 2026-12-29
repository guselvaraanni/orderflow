from collections.abc import Callable
from typing import Protocol

from sqlalchemy.orm import Session

from app.services.order_service import (
    mark_inventory_rejected,
    mark_inventory_reserved,
    mark_payment_completed,
    mark_payment_failed,
)
from shared.events.envelope import EventEnvelope
from shared.events.payloads import (
    InventoryRejectedPayload,
    InventoryReleasePayload,
    InventoryReservedPayload,
    OrderCancelledPayload,
    OrderConfirmedPayload,
    PaymentCompletedPayload,
    PaymentFailedPayload,
    build_event,
    parse_payload,
)
from shared.events.producer import DeliveryInfo
from shared.events.topics import (
    INVENTORY_REJECTED,
    INVENTORY_RELEASE,
    INVENTORY_RESERVED,
    ORDERS_CANCELLED,
    ORDERS_CONFIRMED,
    PAYMENTS_COMPLETED,
    PAYMENTS_FAILED,
)


class Publisher(Protocol):
    def publish(self, topic: str, event: EventEnvelope, key: str | int) -> DeliveryInfo:
        ...


class OrderResultHandler:
    """Updates order status from inventory and payment results."""

    def __init__(
        self, session_factory: Callable[[], Session], publisher: Publisher
    ) -> None:
        self._session_factory = session_factory
        self._publisher = publisher

    def __call__(self, event: EventEnvelope) -> None:
        if event.event_type == INVENTORY_RESERVED:
            reserved = parse_payload(
                event, INVENTORY_RESERVED, InventoryReservedPayload
            )
            with self._session_factory() as db:
                mark_inventory_reserved(
                    db, reserved.order_id, event.event_id, event.event_type
                )
            return

        if event.event_type == INVENTORY_REJECTED:
            rejected = parse_payload(
                event, INVENTORY_REJECTED, InventoryRejectedPayload
            )
            with self._session_factory() as db:
                order = mark_inventory_rejected(
                    db,
                    rejected.order_id,
                    rejected.reason,
                    event.event_id,
                    event.event_type,
                )
            if order.status == "CANCELLED":
                self._publish_cancelled(order.id, order.customer_id, rejected.reason)
            return

        if event.event_type == PAYMENTS_COMPLETED:
            completed = parse_payload(
                event, PAYMENTS_COMPLETED, PaymentCompletedPayload
            )
            with self._session_factory() as db:
                order = mark_payment_completed(
                    db, completed.order_id, event.event_id, event.event_type
                )
            if order.status == "CONFIRMED":
                confirmed_event = build_event(
                    ORDERS_CONFIRMED,
                    OrderConfirmedPayload(
                        order_id=order.id, customer_id=order.customer_id
                    ),
                )
                self._publisher.publish(
                    ORDERS_CONFIRMED, confirmed_event, key=order.id
                )
            return

        failed = parse_payload(event, PAYMENTS_FAILED, PaymentFailedPayload)
        with self._session_factory() as db:
            order = mark_payment_failed(
                db,
                failed.order_id,
                failed.reason,
                event.event_id,
                event.event_type,
            )

        # A confirmed order keeps its reservation. Any other failed payment
        # means stock was reserved and must be returned.
        if order.status == "CANCELLED":
            release = build_event(
                INVENTORY_RELEASE,
                InventoryReleasePayload(
                    order_id=failed.order_id, reason=failed.reason
                ),
            )
            self._publisher.publish(INVENTORY_RELEASE, release, key=failed.order_id)
            self._publish_cancelled(order.id, order.customer_id, failed.reason)

    def _publish_cancelled(
        self, order_id: int, customer_id: int, reason: str
    ) -> None:
        cancelled = build_event(
            ORDERS_CANCELLED,
            OrderCancelledPayload(
                order_id=order_id, customer_id=customer_id, reason=reason
            ),
        )
        self._publisher.publish(ORDERS_CANCELLED, cancelled, key=order_id)
