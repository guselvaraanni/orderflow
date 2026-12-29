from concurrent.futures import ThreadPoolExecutor

from sqlalchemy import select

from app.database import SessionLocal
from app.kafka.handlers import OrderCreatedHandler
from app.models import InventoryReservation, ReservationStatus
from app.services.product_service import add_stock
from tests.test_reservations import FakePublisher, add_product, order_event, stock


def restock(product_id: int, quantity: int) -> None:
    with SessionLocal() as session:
        add_stock(session, product_id, quantity)


def run_concurrently(calls: list) -> None:
    with ThreadPoolExecutor(max_workers=len(calls)) as pool:
        futures = [pool.submit(call) for call in calls]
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


def test_concurrent_restocks_keep_every_addition(db) -> None:
    product_id = add_product(db, "A", 10)

    run_concurrently([lambda: restock(product_id, 5) for _ in range(4)])

    assert stock(product_id) == (30, 0)


def test_concurrent_restock_and_reservation_keep_stock_consistent(db) -> None:
    product_id = add_product(db, "A", 2)
    handler = OrderCreatedHandler(SessionLocal, FakePublisher())

    run_concurrently(
        [
            lambda: restock(product_id, 5),
            lambda: handler(order_event(1001, (product_id, 4))),
        ]
    )

    available, reserved = stock(product_id)
    assert available >= 0
    assert reserved >= 0
    assert available + reserved == 7
    assert reserved == reserved_units(db, product_id)
    assert reserved in {0, 4}


def test_concurrent_restocks_and_reservations_do_not_oversell(db) -> None:
    product_id = add_product(db, "A", 3)
    publisher = FakePublisher()
    handler = OrderCreatedHandler(SessionLocal, publisher)

    calls = [lambda: restock(product_id, 2) for _ in range(2)]
    calls.extend(
        lambda order_id=order_id: handler(order_event(order_id, (product_id, 1)))
        for order_id in range(1, 9)
    )
    run_concurrently(calls)

    available, reserved = stock(product_id)
    reserved_count = [event.event_type for event in publisher.events].count(
        "inventory.reserved"
    )
    assert available >= 0
    assert reserved >= 0
    assert available + reserved == 7
    assert reserved == reserved_units(db, product_id)
    assert reserved == reserved_count
    assert reserved_count <= 7
