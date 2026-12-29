from collections.abc import Callable

from sqlalchemy.orm import Session

from app.services.notification_service import record_notification
from shared.events.envelope import EventEnvelope
from shared.events.payloads import (
    OrderCancelledPayload,
    OrderConfirmedPayload,
    parse_payload,
)
from shared.events.topics import ORDERS_CANCELLED, ORDERS_CONFIRMED


class FinalOrderHandler:
    """Records a notification for a confirmed or cancelled order."""

    def __init__(self, session_factory: Callable[[], Session]) -> None:
        self._session_factory = session_factory

    def __call__(self, event: EventEnvelope) -> None:
        if event.event_type == ORDERS_CONFIRMED:
            confirmed = parse_payload(event, ORDERS_CONFIRMED, OrderConfirmedPayload)
            order_id = confirmed.order_id
            customer_id = confirmed.customer_id
            order_status = confirmed.status
            reason = None
        else:
            cancelled = parse_payload(event, ORDERS_CANCELLED, OrderCancelledPayload)
            order_id = cancelled.order_id
            customer_id = cancelled.customer_id
            order_status = cancelled.status
            reason = cancelled.reason

        with self._session_factory() as db:
            record_notification(
                db,
                event_id=event.event_id,
                order_id=order_id,
                customer_id=customer_id,
                event_type=event.event_type,
                order_status=order_status,
                reason=reason,
            )
