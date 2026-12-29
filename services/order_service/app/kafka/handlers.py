from collections.abc import Callable

from sqlalchemy.orm import Session

from app.services.order_service import mark_inventory_rejected, mark_inventory_reserved
from shared.events.envelope import EventEnvelope
from shared.events.payloads import (
    InventoryRejectedPayload,
    InventoryReservedPayload,
    parse_payload,
)
from shared.events.topics import INVENTORY_REJECTED, INVENTORY_RESERVED


class InventoryResultHandler:
    """Updates order status from inventory reservation results."""

    def __init__(self, session_factory: Callable[[], Session]) -> None:
        self._session_factory = session_factory

    def __call__(self, event: EventEnvelope) -> None:
        if event.event_type == INVENTORY_RESERVED:
            reserved = parse_payload(
                event, INVENTORY_RESERVED, InventoryReservedPayload
            )
            with self._session_factory() as db:
                mark_inventory_reserved(db, reserved.order_id)
            return

        rejected = parse_payload(event, INVENTORY_REJECTED, InventoryRejectedPayload)
        with self._session_factory() as db:
            mark_inventory_rejected(db, rejected.order_id, rejected.reason)
