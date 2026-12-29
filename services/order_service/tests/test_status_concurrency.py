from concurrent.futures import ThreadPoolExecutor

from sqlalchemy import func, select

from app.database import SessionLocal
from app.kafka.handlers import OrderResultHandler
from app.models import Order, OutboxEvent, ProcessedEvent
from tests.client import ApiClient
from tests.test_inventory_results import create_order, outbox_types, rejected, reserved
from tests.test_payment_results import completed, failed


def run_concurrently(handler: OrderResultHandler, events: list) -> None:
    with ThreadPoolExecutor(max_workers=len(events)) as pool:
        futures = [pool.submit(handler, event) for event in events]
        for future in futures:
            future.result(timeout=15)


def status_of(db, order_id: int) -> str:
    db.expire_all()
    order = db.get(Order, order_id)
    assert order is not None
    return order.status


def result_types(db, order_id: int) -> list[str]:
    db.expire_all()
    return [event_type for event_type in outbox_types(db, order_id) if event_type != "orders.created"]


def test_concurrent_duplicate_completed_events_confirm_once(
    client: ApiClient, db, order_payload: dict
) -> None:
    order_id = create_order(client, order_payload)
    handler = OrderResultHandler(SessionLocal)
    handler(reserved(order_id))
    event = completed(order_id)

    run_concurrently(handler, [event] * 4)

    db.expire_all()
    assert status_of(db, order_id) == "CONFIRMED"
    assert result_types(db, order_id) == ["orders.confirmed"]
    assert db.get(ProcessedEvent, event.event_id) is not None
    assert (
        db.scalar(
            select(func.count())
            .select_from(OutboxEvent)
            .where(
                OutboxEvent.message_key == str(order_id),
                OutboxEvent.event_type == "orders.confirmed",
            )
        )
        == 1
    )


def test_concurrent_completed_and_failed_payment_pick_one_final_status(
    client: ApiClient, db, order_payload: dict
) -> None:
    order_id = create_order(client, order_payload)
    handler = OrderResultHandler(SessionLocal)
    handler(reserved(order_id))

    run_concurrently(handler, [completed(order_id), failed(order_id)])

    status = status_of(db, order_id)
    types = result_types(db, order_id)
    assert status in {"CONFIRMED", "CANCELLED"}
    if status == "CONFIRMED":
        assert types == ["orders.confirmed"]
    else:
        assert types == ["inventory.release", "orders.cancelled"]


def test_concurrent_reserved_and_rejected_pick_one_status(
    client: ApiClient, db, order_payload: dict
) -> None:
    order_id = create_order(client, order_payload)
    handler = OrderResultHandler(SessionLocal)

    run_concurrently(handler, [reserved(order_id), rejected(order_id)])

    status = status_of(db, order_id)
    types = result_types(db, order_id)
    assert status in {"INVENTORY_RESERVED", "CANCELLED"}
    if status == "INVENTORY_RESERVED":
        assert types == []
    else:
        assert types == ["orders.cancelled"]


def test_concurrent_reserved_and_completed_end_confirmed(
    client: ApiClient, db, order_payload: dict
) -> None:
    order_id = create_order(client, order_payload)
    handler = OrderResultHandler(SessionLocal)

    run_concurrently(handler, [reserved(order_id), completed(order_id)])

    assert status_of(db, order_id) == "CONFIRMED"
    assert result_types(db, order_id) == ["orders.confirmed"]


def test_concurrent_updates_of_different_orders_stay_independent(
    client: ApiClient, db, order_payload: dict
) -> None:
    first = create_order(client, order_payload)
    second = create_order(client, order_payload)
    handler = OrderResultHandler(SessionLocal)
    handler(reserved(first))
    handler(reserved(second))

    run_concurrently(handler, [completed(first), failed(second)])

    assert status_of(db, first) == "CONFIRMED"
    assert status_of(db, second) == "CANCELLED"
    assert result_types(db, first) == ["orders.confirmed"]
    assert result_types(db, second) == ["inventory.release", "orders.cancelled"]
