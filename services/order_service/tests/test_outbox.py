from sqlalchemy import select
from sqlalchemy.orm import Session

from app.kafka.outbox import publish_unpublished_events
from app.models import OutboxEvent
from shared.events.producer import PublishError
from tests.client import ApiClient


def test_outbox_publisher_skips_already_published_events(
    client: ApiClient, db: Session, order_payload: dict, publisher
) -> None:
    client.post("/api/v1/orders", json=order_payload)
    publish_unpublished_events(db, publisher)
    publisher.published.clear()

    published = publish_unpublished_events(db, publisher)

    assert published == 0
    assert publisher.published == []


def test_outbox_publisher_sends_unpublished_events(
    client: ApiClient, db: Session, order_payload: dict, publisher
) -> None:
    response = client.post("/api/v1/orders", json=order_payload)
    order_id = response.json()["id"]

    published = publish_unpublished_events(db, publisher)

    [(topic, event, key)] = publisher.published
    outbox = db.scalar(
        select(OutboxEvent).where(OutboxEvent.message_key == str(order_id))
    )
    assert published == 1
    assert topic == "orders.created"
    assert str(key) == str(order_id)
    assert outbox is not None
    assert event.event_id == outbox.event_id
    assert event.payload == {
        "order_id": order_id,
        "customer_id": 42,
        "total_amount": "49.98",
        "items": [
            {"product_id": 7, "quantity": 2, "unit_price": "19.99"},
            {"product_id": 9, "quantity": 1, "unit_price": "10.00"},
        ],
    }
    assert outbox.published_at is not None


def test_outbox_publisher_leaves_row_unpublished_on_failure(
    client: ApiClient, db: Session, order_payload: dict, publisher
) -> None:
    response = client.post("/api/v1/orders", json=order_payload)
    order_id = response.json()["id"]
    publisher.error = PublishError("broker down")

    published = publish_unpublished_events(db, publisher)

    outbox = db.scalar(
        select(OutboxEvent).where(OutboxEvent.message_key == str(order_id))
    )
    assert response.status_code == 201
    assert published == 0
    assert publisher.published == []
    assert outbox is not None
    assert outbox.published_at is None
