import time
from uuid import uuid4

import pytest

from app.config import SimulationSettings, get_settings
from app.database import SessionLocal
from app.kafka.handlers import InventoryReservedHandler
from app.services.payment_service import get_payment
from app.services.simulator import PaymentSimulator
from shared.events.connection import (
    KafkaUnavailableError,
    create_topics,
    delete_consumer_group,
    delete_topic,
    get_cluster_metadata,
)
from shared.events.consumer import EventConsumer
from shared.events.envelope import EventEnvelope
from shared.events.producer import DeliveryInfo, EventProducer
from tests.test_payments import reserved_event


class RedirectingPublisher:
    """Sends result events to a temporary topic during the test."""

    def __init__(self, producer: EventProducer, topic: str) -> None:
        self._producer = producer
        self._topic = topic

    def publish(self, _: str, event: EventEnvelope, key: str | int) -> DeliveryInfo:
        return self._producer.publish(self._topic, event, key)


def consume_one(consumer: EventConsumer, handler) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if consumer.poll_once(handler, timeout=0.5):
            return
    pytest.fail("Timed out waiting for Kafka message")


def test_payment_flows_through_kafka(db) -> None:
    servers = get_settings().kafka_bootstrap_servers
    try:
        get_cluster_metadata(servers, timeout=3.0)
    except KafkaUnavailableError:
        pytest.skip(f"Kafka is not running at {servers}")

    suffix = uuid4().hex[:8]
    source, target = f"orderflow.test.in.{suffix}", f"orderflow.test.out.{suffix}"
    groups = [f"test-in-{suffix}", f"test-out-{suffix}"]
    create_topics(servers, [source, target], partitions=1)

    producer = EventProducer(servers, client_id="payment-tests")
    incoming = EventConsumer(servers, groups[0], [source])
    outgoing = EventConsumer(servers, groups[1], [target])
    try:
        producer.publish(source, reserved_event(601), key=601)
        handler = InventoryReservedHandler(
            SessionLocal,
            RedirectingPublisher(producer, target),
            PaymentSimulator(SimulationSettings()),
        )
        consume_one(incoming, handler)

        results: list[EventEnvelope] = []
        consume_one(outgoing, results.append)

        assert results[0].event_type == "payments.completed"
        assert results[0].payload["order_id"] == 601
        assert get_payment(db, 601).status == "COMPLETED"
    finally:
        incoming.close()
        outgoing.close()
        producer.close()
        for group in groups:
            delete_consumer_group(servers, group)
        delete_topic(servers, source)
        delete_topic(servers, target)
