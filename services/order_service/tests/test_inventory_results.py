import pytest
from sqlalchemy import select

from app.database import SessionLocal
from app.kafka.handlers import OrderResultHandler
from app.models import Order, OutboxEvent, ProcessedEvent
from app.services.order_service import OrderNotFoundError
from shared.events.envelope import EventEnvelope, InvalidEventError
from tests.client import ApiClient


@pytest.fixture
def handler() -> OrderResultHandler:
    return OrderResultHandler(SessionLocal)


def reserved(order_id: int) -> EventEnvelope:
    return EventEnvelope(
        event_type="inventory.reserved",
        payload={
            "order_id": order_id,
            "customer_id": 42,
            "total_amount": "39.98",
            "reservation_ids": [1],
            "items": [{"product_id": 7, "quantity": 2}],
        },
    )


def rejected(order_id: int) -> EventEnvelope:
    return EventEnvelope(
        event_type="inventory.rejected",
        payload={
            "order_id": order_id,
            "customer_id": 42,
            "reason": "insufficient_stock",
            "items": [
                {
                    "product_id": 7,
                    "requested_quantity": 2,
                    "available_quantity": 0,
                }
            ],
        },
    )


def create_order(client: ApiClient, order_payload: dict) -> int:
    response = client.post("/api/v1/orders", json=order_payload)
    assert response.status_code == 201
    return response.json()["id"]


def outbox_types(db, order_id: int) -> list[str]:
    rows = db.scalars(
        select(OutboxEvent)
        .where(OutboxEvent.message_key == str(order_id))
        .order_by(OutboxEvent.id)
    )
    return [row.event_type for row in rows]


def test_reserved_event_updates_status(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)

    handler(reserved(order_id))

    order = db.get(Order, order_id)
    assert order is not None
    assert order.status == "INVENTORY_RESERVED"
    assert client.get(f"/api/v1/orders/{order_id}/status").json()["status"] == (
        "INVENTORY_RESERVED"
    )
    assert outbox_types(db, order_id) == ["orders.created"]


def test_rejected_event_cancels_order(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)

    handler(rejected(order_id))

    order = db.get(Order, order_id)
    cancelled = db.scalar(
        select(OutboxEvent).where(
            OutboxEvent.message_key == str(order_id),
            OutboxEvent.event_type == "orders.cancelled",
        )
    )
    assert order is not None
    assert order.status == "CANCELLED"
    assert outbox_types(db, order_id) == ["orders.created", "orders.cancelled"]
    assert cancelled is not None
    assert cancelled.payload["payload"]["reason"] == "insufficient_stock"
    assert cancelled.published_at is None


def test_duplicate_reserved_event_is_ignored(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)
    handler(reserved(order_id))
    handler(reserved(order_id))

    order = db.get(Order, order_id)
    assert order is not None
    assert order.status == "INVENTORY_RESERVED"


def test_redelivered_reserved_event_is_ignored(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)
    event = reserved(order_id)
    handler(event)
    handler(event)

    order = db.get(Order, order_id)
    assert order is not None
    assert order.status == "INVENTORY_RESERVED"
    stored = db.get(ProcessedEvent, event.event_id)
    assert stored is not None
    assert stored.event_type == "inventory.reserved"


def test_redelivered_rejected_event_does_not_store_a_second_cancel(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)
    event = rejected(order_id)
    handler(event)
    handler(event)

    assert outbox_types(db, order_id) == ["orders.created", "orders.cancelled"]


def test_rejection_does_not_undo_a_reservation(
    client: ApiClient, db, order_payload: dict, handler: OrderResultHandler
) -> None:
    order_id = create_order(client, order_payload)
    handler(reserved(order_id))
    handler(rejected(order_id))

    order = db.get(Order, order_id)
    assert order is not None
    assert order.status == "INVENTORY_RESERVED"
    assert outbox_types(db, order_id) == ["orders.created"]


def test_missing_order_raises(
    handler: OrderResultHandler,
) -> None:
    with pytest.raises(OrderNotFoundError):
        handler(reserved(999))


def test_invalid_inventory_event_is_rejected(
    handler: OrderResultHandler,
) -> None:
    event = EventEnvelope(event_type="inventory.reserved", payload={"order_id": 1})

    with pytest.raises(InvalidEventError):
        handler(event)
