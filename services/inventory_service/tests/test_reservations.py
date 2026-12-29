from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.database import SessionLocal
from app.kafka.handlers import OrderCreatedHandler
from app.models import (
    Inventory,
    InventoryReservation,
    ProcessedEvent,
    ReservationStatus,
)
from app.schemas.inventory import ProductCreate
from app.services.product_service import add_stock, create_product
from shared.events.envelope import EventEnvelope, InvalidEventError
from shared.events.producer import DeliveryInfo, PublishError
from tests.client import ApiClient


class FakePublisher:
    def __init__(self) -> None:
        self.events: list[EventEnvelope] = []
        self.fail = False

    def publish(self, topic: str, event: EventEnvelope, key: str | int):
        if self.fail:
            raise PublishError("broker down")
        assert topic == event.event_type
        assert key == event.payload["order_id"]
        self.events.append(event)
        return DeliveryInfo(topic, 0, 0)


@pytest.fixture
def publisher() -> FakePublisher:
    return FakePublisher()


@pytest.fixture
def handler(publisher: FakePublisher) -> OrderCreatedHandler:
    return OrderCreatedHandler(SessionLocal, publisher)


def add_product(db: Session, sku: str, quantity: int) -> int:
    return create_product(
        db, ProductCreate(sku=sku, name=sku, initial_quantity=quantity)
    ).id


def order_event(order_id: int, *items: tuple[int, int]) -> EventEnvelope:
    return EventEnvelope(
        event_type="orders.created",
        payload={
            "order_id": order_id,
            "customer_id": 42,
            "total_amount": "20.00",
            "items": [
                {"product_id": pid, "quantity": qty, "unit_price": "10.00"}
                for pid, qty in items
            ],
        },
    )


def stock(product_id: int) -> tuple[int, int]:
    with SessionLocal() as session:
        row = session.get(Inventory, product_id)
        assert row is not None
        return row.available_quantity, row.reserved_quantity


def test_reserves_all_items(db, handler, publisher, client: ApiClient) -> None:
    a = add_product(db, "A", 10)
    b = add_product(db, "B", 3)

    handler(order_event(1001, (a, 2), (b, 3)))

    assert stock(a) == (8, 2)
    assert stock(b) == (0, 3)
    [event] = publisher.events
    assert event.event_type == "inventory.reserved"
    assert event.payload["order_id"] == 1001
    assert event.payload["total_amount"] == "20.00"
    assert len(event.payload["reservation_ids"]) == 2

    rows = client.get("/api/v1/reservations/1001").json()
    assert [row["status"] for row in rows] == ["RESERVED", "RESERVED"]


def test_insufficient_stock_reserves_nothing(db, handler, publisher) -> None:
    a = add_product(db, "A", 10)
    b = add_product(db, "B", 1)

    handler(order_event(1001, (a, 2), (b, 5)))

    assert stock(a) == (10, 0)
    assert stock(b) == (1, 0)
    [event] = publisher.events
    assert event.event_type == "inventory.rejected"
    assert event.payload["reason"] == "insufficient_stock"
    assert {
        "product_id": b,
        "requested_quantity": 5,
        "available_quantity": 1,
    } in event.payload["items"]


def test_unknown_product_is_rejected(db, handler, publisher) -> None:
    a = add_product(db, "A", 10)

    handler(order_event(1001, (a, 1), (999, 1)))
    handler(order_event(1002, (999, 1)))

    assert stock(a) == (10, 0)
    assert [e.payload["reason"] for e in publisher.events] == [
        "unknown_product",
        "unknown_product",
    ]


def test_duplicate_event_reserves_once(db, handler, publisher) -> None:
    a = add_product(db, "A", 10)
    event = order_event(1001, (a, 4))

    handler(event)
    handler(event)

    assert stock(a) == (6, 4)
    assert db.scalar(select(func.count()).select_from(InventoryReservation)) == 1
    assert publisher.events[0].payload == publisher.events[1].payload
    stored = db.get(ProcessedEvent, event.event_id)
    assert stored is not None
    assert stored.event_type == "orders.created"


def test_rejection_is_kept_after_restock(db, handler, publisher) -> None:
    a = add_product(db, "A", 1)
    event = order_event(1001, (a, 3), (999, 1))
    handler(event)
    add_stock(db, a, 10)

    handler(event)

    assert stock(a) == (11, 0)
    assert publisher.events[1].event_type == "inventory.rejected"
    assert publisher.events[0].payload == publisher.events[1].payload


def test_redelivery_after_publish_failure(db, handler, publisher) -> None:
    a = add_product(db, "A", 10)
    event = order_event(1001, (a, 2))
    publisher.fail = True

    with pytest.raises(PublishError):
        handler(event)

    publisher.fail = False
    handler(event)

    assert stock(a) == (8, 2)
    assert [e.event_type for e in publisher.events] == ["inventory.reserved"]


def test_released_order_is_not_reserved_again(db, handler, publisher) -> None:
    a = add_product(db, "A", 10)
    event = order_event(1001, (a, 2))
    handler(event)
    row = db.scalars(select(InventoryReservation)).one()
    row.status = ReservationStatus.RELEASED.value
    db.commit()

    handler(event)

    assert len(publisher.events) == 1


def test_concurrent_orders_do_not_oversell(db, handler, publisher) -> None:
    a = add_product(db, "A", 3)
    events = [order_event(order_id, (a, 1)) for order_id in range(1, 9)]

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(handler, events))

    types = [e.event_type for e in publisher.events]
    assert types.count("inventory.reserved") == 3
    assert types.count("inventory.rejected") == 5
    assert stock(a) == (0, 3)


def test_concurrent_overlapping_products_do_not_deadlock(
    db, handler, publisher
) -> None:
    first = add_product(db, "LOCK-A", 20)
    second = add_product(db, "LOCK-B", 20)
    events = []
    for order_id in range(1, 9):
        # Alternate item order so the two products would deadlock if locks
        # were taken in request order instead of product_id order.
        if order_id % 2:
            events.append(order_event(order_id, (second, 1), (first, 1)))
        else:
            events.append(order_event(order_id, (first, 1), (second, 1)))

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(handler, event) for event in events]
        for future in futures:
            future.result(timeout=15)

    types = [event.event_type for event in publisher.events]
    assert types.count("inventory.reserved") == 8
    assert stock(first) == (12, 8)
    assert stock(second) == (12, 8)


def test_concurrent_duplicates_reserve_once(db, handler, publisher) -> None:
    a = add_product(db, "A", 10)
    event = order_event(1001, (a, 2))

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(handler, [event] * 4))

    assert stock(a) == (8, 2)
    assert {e.event_type for e in publisher.events} == {"inventory.reserved"}


@pytest.mark.parametrize(
    "event",
    [
        EventEnvelope(event_type="orders.created", payload={"order_id": 1}),
        EventEnvelope(event_type="payments.failed", payload={}),
        order_event(1001, (1, 1), (1, 2)),
        order_event(1001, (1, 1)).model_copy(update={"event_version": 2}),
    ],
)
def test_invalid_events_are_rejected(handler, publisher, event) -> None:
    with pytest.raises(InvalidEventError):
        handler(event)
    assert publisher.events == []
