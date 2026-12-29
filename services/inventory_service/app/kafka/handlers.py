from collections.abc import Callable
from typing import Protocol

from sqlalchemy.orm import Session

from app.services.reservation_service import release_for_order, reserve_for_order
from shared.events.envelope import EventEnvelope
from shared.events.payloads import (
    InventoryReleasePayload,
    OrderCreatedPayload,
    parse_payload,
)
from shared.events.producer import DeliveryInfo
from shared.events.topics import INVENTORY_RELEASE, ORDERS_CREATED


class Publisher(Protocol):
    def publish(self, topic: str, event: EventEnvelope, key: str | int) -> DeliveryInfo:
        ...


class OrderCreatedHandler:
    def __init__(
        self, session_factory: Callable[[], Session], publisher: Publisher
    ) -> None:
        self._session_factory = session_factory
        self._publisher = publisher

    def __call__(self, event: EventEnvelope) -> None:
        if event.event_type == INVENTORY_RELEASE:
            release = parse_payload(event, INVENTORY_RELEASE, InventoryReleasePayload)
            with self._session_factory() as db:
                release_for_order(
                    db, release.order_id, event.event_id, event.event_type
                )
            return

        order = parse_payload(event, ORDERS_CREATED, OrderCreatedPayload)

        with self._session_factory() as db:
            result = reserve_for_order(
                db, order, event.event_id, event.event_type
            )

        # Publish after the database commit. If this fails, the offset is not
        # committed and the redelivered event republishes the stored decision.
        if result is not None:
            self._publisher.publish(result.event_type, result, key=order.order_id)
