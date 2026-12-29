import pytest

from app import main
from app.kafka.health import KafkaHealth, check_kafka
from tests.client import ApiClient


def test_kafka_health_ok(client: ApiClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    monkeypatch.setattr(
        main,
        "check_kafka",
        lambda servers: KafkaHealth(reachable=True, brokers=[servers]),
    )

    response = client.get("/health/kafka")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "bootstrap_servers": "localhost:9092",
        "brokers": ["localhost:9092"],
    }


def test_kafka_health_unavailable(
    client: ApiClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Nothing listens on port 1, so this exercises the real client failure path.
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1")
    monkeypatch.setattr(
        main, "check_kafka", lambda servers: check_kafka(servers, timeout=1.0)
    )

    response = client.get("/health/kafka")

    assert response.status_code == 503
    assert response.json() == {
        "status": "unavailable",
        "bootstrap_servers": "127.0.0.1:1",
        "brokers": [],
    }
