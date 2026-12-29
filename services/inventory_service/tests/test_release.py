from sqlalchemy import select

from app.database import SessionLocal
from app.kafka.handlers import OrderCreatedHandler
from app.models import InventoryReservation, ProcessedEvent, ReservationStatus
from shared.events.envelope import EventEnvelope
from tests.test_reservations import FakePublisher, add_product, order_event, stock


def release_event(order_id: int) -> EventEnvelope:
    return EventEnvelope(
        event_type="inventory.release",
        payload={"order_id": order_id, "reason": "simulated_decline"},
    )


def test_release_returns_reserved_stock(db) -> None:
    product_id = add_product(db, "A", 10)
    handler = OrderCreatedHandler(SessionLocal, FakePublisher())
    handler(order_event(1001, (product_id, 4)))

    handler(release_event(1001))

    assert stock(product_id) == (10, 0)
    row = db.scalars(select(InventoryReservation)).one()
    assert row.status == ReservationStatus.RELEASED.value


def test_duplicate_release_does_not_return_stock_twice(db) -> None:
    product_id = add_product(db, "A", 10)
    handler = OrderCreatedHandler(SessionLocal, FakePublisher())
    handler(order_event(1001, (product_id, 4)))

    event = release_event(1001)
    handler(event)
    handler(event)

    assert stock(product_id) == (10, 0)
    stored = db.get(ProcessedEvent, event.event_id)
    assert stored is not None
    assert stored.event_type == "inventory.release"


def test_release_of_rejected_order_changes_nothing(db) -> None:
    product_id = add_product(db, "A", 1)
    handler = OrderCreatedHandler(SessionLocal, FakePublisher())
    handler(order_event(1001, (product_id, 3)))

    handler(release_event(1001))

    assert stock(product_id) == (1, 0)
    row = db.scalars(select(InventoryReservation)).one()
    assert row.status == ReservationStatus.REJECTED.value


def test_release_before_reservation_is_ignored(db) -> None:
    product_id = add_product(db, "A", 10)
    handler = OrderCreatedHandler(SessionLocal, FakePublisher())

    handler(release_event(1001))
    handler(order_event(1001, (product_id, 2)))

    # The later reservation still happens. Payment cannot fail before
    # inventory has reserved, so this order is only a safety check.
    assert stock(product_id) == (8, 2)
