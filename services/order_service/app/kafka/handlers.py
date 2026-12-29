from collections.abc import Callable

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
    InventoryReservedPayload,
    PaymentCompletedPayload,
    PaymentFailedPayload,
    parse_payload,
)
from shared.events.topics import (
    INVENTORY_REJECTED,
    INVENTORY_RESERVED,
    PAYMENTS_COMPLETED,
    PAYMENTS_FAILED,
)


class OrderResultHandler:
    """Updates order status from inventory and payment results."""

    def __init__(self, session_factory: Callable[[], Session]) -> None:
        self._session_factory = session_factory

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
                mark_inventory_rejected(
                    db,
                    rejected.order_id,
                    rejected.reason,
                    event.event_id,
                    event.event_type,
                )
            return

        if event.event_type == PAYMENTS_COMPLETED:
            completed = parse_payload(
                event, PAYMENTS_COMPLETED, PaymentCompletedPayload
            )
            with self._session_factory() as db:
                mark_payment_completed(
                    db, completed.order_id, event.event_id, event.event_type
                )
            return

        failed = parse_payload(event, PAYMENTS_FAILED, PaymentFailedPayload)
        with self._session_factory() as db:
            mark_payment_failed(
                db,
                failed.order_id,
                failed.reason,
                event.event_id,
                event.event_type,
            )
