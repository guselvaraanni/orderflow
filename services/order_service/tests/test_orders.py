from decimal import Decimal

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from app.database import get_db
from app.main import app
from app.models import Order, OrderItem, OutboxEvent
from app.schemas.order import OrderCreate, OrderItemCreate
from app.services import order_service
from shared.events.producer import PublishError
from tests.client import ApiClient


def create(client: ApiClient, payload: dict) -> dict:
    response = client.post("/api/v1/orders", json=payload)
    assert response.status_code == 201
    return response.json()


def test_create_order_starts_pending(client: ApiClient, order_payload: dict) -> None:
    body = create(client, order_payload)

    assert body["id"] > 0
    assert body["customer_id"] == 42
    assert body["status"] == "PENDING"
    assert body["total_amount"] == "49.98"
    items = [(i["product_id"], i["quantity"], i["unit_price"]) for i in body["items"]]
    assert items == [(7, 2, "19.99"), (9, 1, "10.00")]
    assert body["created_at"]
    assert body["updated_at"]


def test_create_order_persists_rows(
    client: ApiClient, db: Session, order_payload: dict
) -> None:
    body = create(client, order_payload)

    order = db.get(Order, body["id"])
    assert order is not None
    assert order.status == "PENDING"
    assert order.total_amount == Decimal("49.98")
    assert len(order.items) == 2


def test_get_order(client: ApiClient, order_payload: dict) -> None:
    created = create(client, order_payload)

    response = client.get(f"/api/v1/orders/{created['id']}")

    assert response.status_code == 200
    assert response.json() == created


def test_get_order_status(client: ApiClient, order_payload: dict) -> None:
    created = create(client, order_payload)

    response = client.get(f"/api/v1/orders/{created['id']}/status")

    assert response.status_code == 200
    assert response.json() == {
        "order_id": created["id"],
        "status": "PENDING",
        "updated_at": created["updated_at"],
    }


@pytest.mark.parametrize("path", ["/api/v1/orders/999", "/api/v1/orders/999/status"])
def test_missing_order_returns_404(client: ApiClient, path: str) -> None:
    response = client.get(path)

    assert response.status_code == 404
    assert response.json() == {"detail": "Order 999 not found"}


@pytest.mark.parametrize("order_id", ["0", "-1", "abc", str(2**63)])
def test_invalid_order_id_returns_422(client: ApiClient, order_id: str) -> None:
    assert client.get(f"/api/v1/orders/{order_id}").status_code == 422


def test_list_orders_empty(client: ApiClient) -> None:
    response = client.get("/api/v1/orders")

    assert response.status_code == 200
    assert response.json() == {"items": [], "total": 0, "limit": 20, "offset": 0}


def test_list_orders_filters_by_customer(
    client: ApiClient, order_payload: dict
) -> None:
    first = create(client, order_payload)
    second = create(client, order_payload)
    create(client, {**order_payload, "customer_id": 77})

    body = client.get("/api/v1/orders", params={"customer_id": 42}).json()

    assert body["total"] == 2
    assert [order["id"] for order in body["items"]] == [second["id"], first["id"]]


def test_list_orders_pagination(client: ApiClient, order_payload: dict) -> None:
    ids = [create(client, order_payload)["id"] for _ in range(3)]

    body = client.get("/api/v1/orders", params={"limit": 2, "offset": 1}).json()

    assert body["total"] == 3
    assert body["limit"] == 2
    assert body["offset"] == 1
    assert [order["id"] for order in body["items"]] == [ids[1], ids[0]]


@pytest.mark.parametrize(
    "params", [{"limit": 0}, {"limit": 101}, {"offset": -1}, {"customer_id": 0}]
)
def test_invalid_list_params_return_422(client: ApiClient, params: dict) -> None:
    assert client.get("/api/v1/orders", params=params).status_code == 422


ITEM = {"product_id": 7, "quantity": 2, "unit_price": "19.99"}


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"customer_id": 42, "items": []},
        {"customer_id": 0, "items": [ITEM]},
        {"customer_id": 42, "items": [{**ITEM, "product_id": -1}]},
        {"customer_id": 42, "items": [{**ITEM, "quantity": 0}]},
        {"customer_id": 42, "items": [{**ITEM, "unit_price": "0"}]},
        {"customer_id": 42, "items": [{**ITEM, "unit_price": "-5.00"}]},
        {"customer_id": 42, "items": [{**ITEM, "unit_price": "1.999"}]},
        {"customer_id": 42, "items": [ITEM, ITEM]},
        {"customer_id": 42, "items": [ITEM], "status": "CONFIRMED"},
        {
            "customer_id": 42,
            "items": [{**ITEM, "quantity": 10_000, "unit_price": "9999999.99"}],
        },
    ],
    ids=[
        "empty-body",
        "no-items",
        "bad-customer",
        "bad-product",
        "zero-quantity",
        "zero-price",
        "negative-price",
        "too-many-decimals",
        "duplicate-product",
        "client-supplied-status",
        "total-overflow",
    ],
)
def test_invalid_create_payload_returns_422(
    client: ApiClient, db: Session, payload: dict
) -> None:
    response = client.post("/api/v1/orders", json=payload)

    assert response.status_code == 422
    assert db.scalar(select(func.count()).select_from(Order)) == 0


def test_failed_item_insert_rolls_back_order(db: Session) -> None:
    # Bypass request validation to force a database error on the item insert.
    bad_item = OrderItemCreate.model_construct(
        product_id=7, quantity=0, unit_price=Decimal("10.00")
    )
    good_item = OrderItemCreate(product_id=8, quantity=1, unit_price=Decimal("5.00"))
    data = OrderCreate.model_construct(customer_id=42, items=[good_item, bad_item])

    with pytest.raises(IntegrityError):
        order_service.create_order(db, data)

    assert db.scalar(select(func.count()).select_from(Order)) == 0
    assert db.scalar(select(func.count()).select_from(OrderItem)) == 0


def test_database_rejects_unknown_status(db: Session) -> None:
    db.add(Order(customer_id=1, status="SHIPPED", total_amount=Decimal("1.00")))

    with pytest.raises(IntegrityError):
        db.commit()
    db.rollback()


def test_health(client: ApiClient) -> None:
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "service": "order-service",
        "consumer": "disabled",
        "outbox": "disabled",
    }


class UnavailableSession:
    def _fail(self, *args, **kwargs):
        raise OperationalError("SELECT 1", {}, Exception("connection refused"))

    execute = scalars = scalar = get = commit = flush = _fail

    def add(self, instance) -> None:
        pass

    def rollback(self) -> None:
        pass


@pytest.fixture
def unavailable_db(client: ApiClient):
    app.dependency_overrides[get_db] = lambda: UnavailableSession()
    yield client
    app.dependency_overrides.clear()


def test_health_reports_unavailable_database(unavailable_db: ApiClient) -> None:
    response = unavailable_db.get("/health")

    assert response.status_code == 503
    assert response.json()["status"] == "unhealthy"
    assert response.json()["consumer"] == "disabled"
    assert response.json()["outbox"] == "disabled"


def test_create_order_reports_unavailable_database(
    unavailable_db: ApiClient, order_payload: dict
) -> None:
    response = unavailable_db.post("/api/v1/orders", json=order_payload)

    assert response.status_code == 503
    assert response.json() == {"detail": "Database unavailable"}


def test_create_order_publishes_orders_created(
    client: ApiClient, db: Session, order_payload: dict, publisher
) -> None:
    body = create(client, order_payload)

    [(topic, event, key)] = publisher.published
    assert topic == "orders.created"
    assert key == body["id"]
    assert event.event_type == "orders.created"
    assert event.payload == {
        "order_id": body["id"],
        "customer_id": 42,
        "total_amount": "49.98",
        "items": [
            {"product_id": 7, "quantity": 2, "unit_price": "19.99"},
            {"product_id": 9, "quantity": 1, "unit_price": "10.00"},
        ],
    }
    outbox = db.scalar(
        select(OutboxEvent).where(OutboxEvent.message_key == str(body["id"]))
    )
    assert outbox is not None
    assert outbox.event_id == event.event_id
    assert outbox.published_at is not None


def test_invalid_order_is_not_published(
    client: ApiClient, db: Session, publisher
) -> None:
    client.post("/api/v1/orders", json={})

    assert publisher.published == []
    assert db.scalar(select(func.count()).select_from(OutboxEvent)) == 0


def test_publish_failure_reports_saved_order(
    client: ApiClient, db: Session, order_payload: dict, publisher
) -> None:
    publisher.error = PublishError("broker down")

    response = client.post("/api/v1/orders", json=order_payload)

    assert response.status_code == 503
    order_id = response.json()["order_id"]
    assert db.get(Order, order_id).status == "PENDING"
    outbox = db.scalar(
        select(OutboxEvent).where(OutboxEvent.message_key == str(order_id))
    )
    assert outbox is not None
    assert outbox.event_type == "orders.created"
    assert outbox.published_at is None
