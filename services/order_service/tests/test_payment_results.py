import pytest
from sqlalchemy import select

from app.database import SessionLocal
from app.kafka.handlers import OrderResultHandler
from app.models import Order, OutboxEvent, ProcessedEvent
from app.services.order_service import OrderNotFoundError
from shared.events.envelope import EventEnvelope, InvalidEventError
from tests.client import ApiClient
from tests.test_inventory_results import (
    create_order,
    outbox_types,
    rejected,
    reserved,
)


@pytest.fixture
def handler() -> OrderResultHandler:
    return OrderResultHandler(SessionLocal)


def completed(order_id: int) -> EventEnvelope:
    return EventEnvelope(
        event_type="payments.completed",
        payload={
            "order_id": order_id,
            "customer_id": 42,
            "payment_id": 1,
            "amount": "39.98",
            "status": "COMPLETED",
        },
    )


def failed(order_id: int) -> EventEnvelope:
    return EventEnvelope(
        event_type="payments.failed",
        payload={
            "order_id": order_id,
            "customer_id": 42,
            "payment_id": 1,
            "amount": "39.98",
            "status": "FAILED",
            "reason": "simulated_decline",
        },
    )


def status_of(db, order_id: int) -> str:
    order = db.get(Order, order_id)
    assert order is not None
    return order.status


def test_completed_payment_confirms_reserved_order(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)
    handler(reserved(order_id))

    handler(completed(order_id))

    confirmed = db.scalar(
        select(OutboxEvent).where(
            OutboxEvent.message_key == str(order_id),
            OutboxEvent.event_type == "orders.confirmed",
        )
    )
    assert status_of(db, order_id) == "CONFIRMED"
    assert outbox_types(db, order_id) == ["orders.created", "orders.confirmed"]
    assert confirmed is not None
    assert confirmed.payload["payload"] == {
        "order_id": order_id,
        "customer_id": 42,
        "status": "CONFIRMED",
    }
    assert confirmed.published_at is None


def test_failed_payment_cancels_reserved_order(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)
    handler(reserved(order_id))

    handler(failed(order_id))

    release = db.scalar(
        select(OutboxEvent).where(
            OutboxEvent.message_key == str(order_id),
            OutboxEvent.event_type == "inventory.release",
        )
    )
    cancelled = db.scalar(
        select(OutboxEvent).where(
            OutboxEvent.message_key == str(order_id),
            OutboxEvent.event_type == "orders.cancelled",
        )
    )
    assert status_of(db, order_id) == "CANCELLED"
    assert outbox_types(db, order_id) == [
        "orders.created",
        "inventory.release",
        "orders.cancelled",
    ]
    assert release is not None
    assert release.payload["payload"] == {
        "order_id": order_id,
        "reason": "simulated_decline",
    }
    assert cancelled is not None
    assert cancelled.payload["payload"]["status"] == "CANCELLED"


def test_payment_before_inventory_result_still_confirms(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)

    handler(completed(order_id))
    handler(reserved(order_id))

    assert status_of(db, order_id) == "CONFIRMED"
    assert outbox_types(db, order_id) == ["orders.created", "orders.confirmed"]


def test_duplicate_completed_event_is_ignored(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)
    handler(completed(order_id))
    handler(completed(order_id))

    assert status_of(db, order_id) == "CONFIRMED"
    assert outbox_types(db, order_id) == ["orders.created", "orders.confirmed"]


def test_redelivered_completed_event_does_not_change_status(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)
    event = completed(order_id)
    handler(event)
    handler(event)

    assert status_of(db, order_id) == "CONFIRMED"
    stored = db.get(ProcessedEvent, event.event_id)
    assert stored is not None
    assert stored.event_type == "payments.completed"
    assert outbox_types(db, order_id) == ["orders.created", "orders.confirmed"]


def test_failed_payment_does_not_undo_confirmation(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)
    handler(completed(order_id))
    handler(failed(order_id))

    assert status_of(db, order_id) == "CONFIRMED"
    assert outbox_types(db, order_id) == ["orders.created", "orders.confirmed"]


def test_completed_payment_does_not_reopen_cancelled_order(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)
    handler(rejected(order_id))
    handler(completed(order_id))

    assert status_of(db, order_id) == "CANCELLED"
    assert outbox_types(db, order_id) == ["orders.created", "orders.cancelled"]


def test_missing_order_raises(handler: OrderResultHandler) -> None:
    with pytest.raises(OrderNotFoundError):
        handler(completed(999))


def test_invalid_payment_event_is_rejected(handler: OrderResultHandler) -> None:
    event = EventEnvelope(event_type="payments.completed", payload={"order_id": 1})

    with pytest.raises(InvalidEventError):
        handler(event)
