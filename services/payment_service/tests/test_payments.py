from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal

import pytest
from sqlalchemy import func, select

from app.config import SimulationMode, SimulationSettings, get_simulation_settings
from app.database import SessionLocal
from app.kafka.handlers import InventoryReservedHandler
from app.models import Payment, ProcessedEvent
from app.services.simulator import PaymentSimulator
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


def make_handler(publisher: FakePublisher, mode: SimulationMode = "success"):
    simulator = PaymentSimulator(SimulationSettings(mode=mode))
    return InventoryReservedHandler(SessionLocal, publisher, simulator)


def reserved_event(order_id: int = 1001, amount: str = "39.98") -> EventEnvelope:
    return EventEnvelope(
        event_type="inventory.reserved",
        payload={
            "order_id": order_id,
            "customer_id": 42,
            "total_amount": amount,
            "reservation_ids": [501],
            "items": [{"product_id": 7, "quantity": 2}],
        },
    )


def payment_count(db) -> int:
    return db.scalar(select(func.count()).select_from(Payment)) or 0


def test_successful_payment(db, publisher, client: ApiClient) -> None:
    make_handler(publisher)(reserved_event())

    [event] = publisher.events
    assert event.event_type == "payments.completed"
    assert event.payload == {
        "order_id": 1001,
        "customer_id": 42,
        "payment_id": 1,
        "amount": "39.98",
        "status": "COMPLETED",
    }

    body = client.get("/api/v1/payments/1001").json()
    assert body["status"] == "COMPLETED"
    assert body["failure_reason"] is None
    assert body["amount"] == "39.98"


def test_failed_payment(publisher, client: ApiClient) -> None:
    make_handler(publisher, "failure")(reserved_event())

    [event] = publisher.events
    assert event.event_type == "payments.failed"
    assert event.payload["status"] == "FAILED"
    assert event.payload["reason"] == "simulated_decline"
    assert client.get("/api/v1/payments/1001").json()["status"] == "FAILED"


def test_limit_mode(publisher) -> None:
    handler = make_handler(publisher, "limit")

    handler(reserved_event(1, "1000.00"))
    handler(reserved_event(2, "1000.01"))

    assert [e.event_type for e in publisher.events] == [
        "payments.completed",
        "payments.failed",
    ]
    assert publisher.events[1].payload["reason"] == "simulated_amount_limit_exceeded"


@pytest.mark.parametrize(("value", "fails"), [(0.1, True), (0.5, False)])
def test_random_mode(value: float, fails: bool) -> None:
    simulator = PaymentSimulator(
        SimulationSettings(mode="random", failure_rate=0.2), lambda: value
    )

    assert (simulator.failure_reason(Decimal("10.00")) is not None) is fails


def test_duplicate_event_reuses_first_result(db, publisher) -> None:
    event = reserved_event(amount="20")
    make_handler(publisher, "failure")(event)

    # Even with a different simulation mode, the stored result is reused.
    make_handler(publisher, "success")(event)

    assert payment_count(db) == 1
    first, second = publisher.events
    assert second.event_type == "payments.failed"
    assert first.payload == second.payload
    stored = db.get(ProcessedEvent, event.event_id)
    assert stored is not None
    assert stored.event_type == "inventory.reserved"


def test_redelivery_after_publish_failure(db, publisher) -> None:
    handler = make_handler(publisher)
    publisher.fail = True
    with pytest.raises(PublishError):
        handler(reserved_event())

    publisher.fail = False
    handler(reserved_event())

    assert payment_count(db) == 1
    assert [e.event_type for e in publisher.events] == ["payments.completed"]


def test_concurrent_duplicates_create_one_payment(db, publisher) -> None:
    handler = make_handler(publisher)

    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(handler, [reserved_event()] * 6))

    assert payment_count(db) == 1
    assert {e.payload["payment_id"] for e in publisher.events} == {1}


@pytest.mark.parametrize(
    "event",
    [
        EventEnvelope(event_type="inventory.reserved", payload={"order_id": 1}),
        EventEnvelope(event_type="orders.created", payload={}),
        reserved_event(amount="-1.00"),
    ],
)
def test_invalid_events_are_rejected(db, publisher, event) -> None:
    with pytest.raises(InvalidEventError):
        make_handler(publisher)(event)

    assert payment_count(db) == 0
    assert publisher.events == []


def test_list_payments(publisher, client: ApiClient) -> None:
    make_handler(publisher)(reserved_event(1))
    make_handler(publisher, "failure")(reserved_event(2))

    body = client.get("/api/v1/payments").json()
    assert body["total"] == 2
    assert [p["order_id"] for p in body["items"]] == [2, 1]

    failed = client.get("/api/v1/payments", params={"status": "FAILED"}).json()
    assert [p["order_id"] for p in failed["items"]] == [2]


def test_api_errors(client: ApiClient) -> None:
    missing = client.get("/api/v1/payments/999")

    assert missing.status_code == 404
    assert missing.json() == {"detail": "Payment for order 999 not found"}
    assert client.get("/api/v1/payments/0").status_code == 422
    assert client.get("/api/v1/payments", params={"status": "X"}).status_code == 422


def test_health(client: ApiClient) -> None:
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["service"] == "payment-service"


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("PAYMENT_SIMULATION_MODE", "sometimes"),
        ("PAYMENT_SIMULATION_MAX_AMOUNT", "abc"),
        ("PAYMENT_SIMULATION_MAX_AMOUNT", "0"),
        ("PAYMENT_SIMULATION_FAILURE_RATE", "1.5"),
    ],
)
def test_invalid_simulation_settings(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    monkeypatch.setenv(name, value)

    with pytest.raises(RuntimeError):
        get_simulation_settings()
