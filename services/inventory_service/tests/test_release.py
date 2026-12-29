from concurrent.futures import ThreadPoolExecutor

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


def run_concurrently(handler, events: list[EventEnvelope]) -> None:
    with ThreadPoolExecutor(max_workers=len(events)) as pool:
        futures = [pool.submit(handler, event) for event in events]
        for future in futures:
            future.result(timeout=15)


def reserved_units(db, product_id: int) -> int:
    db.expire_all()
    rows = db.scalars(
        select(InventoryReservation).where(
            InventoryReservation.product_id == product_id,
            InventoryReservation.status == ReservationStatus.RESERVED.value,
        )
    )
    return sum(row.quantity for row in rows)


def test_concurrent_releases_return_stock_once(db) -> None:
    product_id = add_product(db, "A", 10)
    handler = OrderCreatedHandler(SessionLocal, FakePublisher())
    handler(order_event(1001, (product_id, 4)))

    run_concurrently(handler, [release_event(1001) for _ in range(4)])

    assert stock(product_id) == (10, 0)
    db.expire_all()
    row = db.scalars(select(InventoryReservation)).one()
    assert row.status == ReservationStatus.RELEASED.value


def test_concurrent_overlapping_releases_do_not_deadlock(db) -> None:
    first = add_product(db, "LOCK-A", 20)
    second = add_product(db, "LOCK-B", 20)
    handler = OrderCreatedHandler(SessionLocal, FakePublisher())
    for order_id in range(1, 5):
        if order_id % 2:
            handler(order_event(order_id, (second, 1), (first, 1)))
        else:
            handler(order_event(order_id, (first, 1), (second, 1)))

    run_concurrently(handler, [release_event(order_id) for order_id in range(1, 5)])

    assert stock(first) == (20, 0)
    assert stock(second) == (20, 0)


def test_concurrent_reserve_and_release_keep_stock_consistent(db) -> None:
    product_id = add_product(db, "A", 10)
    handler = OrderCreatedHandler(SessionLocal, FakePublisher())
    for order_id in range(1, 4):
        handler(order_event(order_id, (product_id, 2)))

    events = [release_event(order_id) for order_id in range(1, 4)]
    events.extend(order_event(order_id, (product_id, 2)) for order_id in range(4, 7))
    run_concurrently(handler, events)

    available, reserved = stock(product_id)
    assert available >= 0
    assert reserved >= 0
    assert available + reserved == 10
    assert reserved == reserved_units(db, product_id)


def test_concurrent_reserve_and_release_of_same_order_keep_stock_balanced(db) -> None:
    product_id = add_product(db, "A", 10)
    handler = OrderCreatedHandler(SessionLocal, FakePublisher())

    run_concurrently(
        handler, [order_event(1001, (product_id, 3)), release_event(1001)]
    )

    available, reserved = stock(product_id)
    assert available >= 0
    assert reserved >= 0
    assert available + reserved == 10
    assert reserved == reserved_units(db, product_id)
