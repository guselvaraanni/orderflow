from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import func, select

from app.database import SessionLocal
from app.kafka.handlers import FinalOrderHandler
from app.models import Notification, ProcessedEvent
from shared.events.envelope import EventEnvelope, InvalidEventError
from tests.client import ApiClient


@pytest.fixture
def handler() -> FinalOrderHandler:
    return FinalOrderHandler(SessionLocal)


def confirmed(order_id: int = 1001) -> EventEnvelope:
    return EventEnvelope(
        event_type="orders.confirmed",
        payload={"order_id": order_id, "customer_id": 42, "status": "CONFIRMED"},
    )


def cancelled(order_id: int = 1002) -> EventEnvelope:
    return EventEnvelope(
        event_type="orders.cancelled",
        payload={
            "order_id": order_id,
            "customer_id": 42,
            "status": "CANCELLED",
            "reason": "simulated_decline",
        },
    )


def test_confirmed_event_is_recorded(handler, client: ApiClient) -> None:
    handler(confirmed())

    body = client.get("/api/v1/notifications").json()
    assert body["total"] == 1
    item = body["items"][0]
    assert item["order_id"] == 1001
    assert item["order_status"] == "CONFIRMED"
    assert item["status"] == "RECORDED"
    assert item["reason"] is None


def test_cancelled_event_is_recorded(handler, client: ApiClient) -> None:
    handler(cancelled())

    item = client.get("/api/v1/notifications", params={"order_id": 1002}).json()[
        "items"
    ][0]
    assert item["order_status"] == "CANCELLED"
    assert item["reason"] == "simulated_decline"


def test_duplicate_event_creates_one_notification(db, handler) -> None:
    event = confirmed()

    handler(event)
    handler(event)

    assert db.scalar(select(func.count()).select_from(Notification)) == 1
    stored = db.get(ProcessedEvent, event.event_id)
    assert stored is not None
    assert stored.event_type == "orders.confirmed"


def test_concurrent_duplicates_create_one_notification(db, handler) -> None:
    event = confirmed()

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(handler, event) for _ in range(4)]
        for future in futures:
            future.result(timeout=15)

    db.expire_all()
    assert db.scalar(select(func.count()).select_from(Notification)) == 1
    assert db.get(ProcessedEvent, event.event_id) is not None


def test_list_filters_by_order(handler, client: ApiClient) -> None:
    handler(confirmed(1))
    handler(cancelled(2))

    body = client.get("/api/v1/notifications", params={"order_id": 2}).json()

    assert body["total"] == 1
    assert body["items"][0]["order_id"] == 2


def test_invalid_event_is_rejected(db, handler) -> None:
    event = EventEnvelope(event_type="orders.confirmed", payload={"order_id": 1})

    with pytest.raises(InvalidEventError):
        handler(event)
    assert db.scalar(select(func.count()).select_from(Notification)) == 0


def test_health(client: ApiClient) -> None:
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["service"] == "notification-service"
