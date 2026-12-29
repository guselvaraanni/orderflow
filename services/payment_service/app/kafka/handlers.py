from collections.abc import Callable
from typing import Protocol

from sqlalchemy.orm import Session

from app.services.payment_service import process_payment
from app.services.simulator import PaymentSimulator
from shared.events.envelope import EventEnvelope
from shared.events.payloads import InventoryReservedPayload, parse_payload
from shared.events.producer import DeliveryInfo
from shared.events.topics import INVENTORY_RESERVED


class Publisher(Protocol):
    def publish(self, topic: str, event: EventEnvelope, key: str | int) -> DeliveryInfo:
        ...


class InventoryReservedHandler:
    def __init__(
        self,
        session_factory: Callable[[], Session],
        publisher: Publisher,
        simulator: PaymentSimulator,
    ) -> None:
        self._session_factory = session_factory
        self._publisher = publisher
        self._simulator = simulator

    def __call__(self, event: EventEnvelope) -> None:
        reservation = parse_payload(event, INVENTORY_RESERVED, InventoryReservedPayload)

        with self._session_factory() as db:
            result = process_payment(
                db,
                reservation,
                self._simulator,
                event.event_id,
                event.event_type,
            )

        # If publishing fails, redelivery resends the stored payment result.
        self._publisher.publish(result.event_type, result, key=reservation.order_id)
