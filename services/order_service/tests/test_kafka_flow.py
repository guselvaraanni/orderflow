import time
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.config import get_settings
from app.database import SessionLocal
from app.kafka.outbox import publish_unpublished_events
from app.models import OutboxEvent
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
from tests.client import ApiClient


class RedirectingPublisher:
    """Sends outbox events to a temporary topic during the test."""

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


def test_outbox_event_flows_through_kafka(
    client: ApiClient, db, order_payload: dict
) -> None:
    servers = get_settings().kafka_bootstrap_servers
    try:
        get_cluster_metadata(servers, timeout=3.0)
    except KafkaUnavailableError:
        pytest.skip(f"Kafka is not running at {servers}")

    response = client.post("/api/v1/orders", json=order_payload)
    assert response.status_code == 201
    order_id = response.json()["id"]

    suffix = uuid4().hex[:8]
    target = f"orderflow.test.out.{suffix}"
    group = f"test-out-{suffix}"
    create_topics(servers, [target], partitions=1)

    producer = EventProducer(servers, client_id="order-tests")
    outgoing = EventConsumer(servers, group, [target])
    session = SessionLocal()
    try:
        published = publish_unpublished_events(
            session, RedirectingPublisher(producer, target)
        )
        results: list[EventEnvelope] = []
        consume_one(outgoing, results.append)

        db.expire_all()
        outbox = db.scalar(
            select(OutboxEvent).where(OutboxEvent.message_key == str(order_id))
        )
        assert published == 1
        assert results[0].event_type == "orders.created"
        assert results[0].payload["order_id"] == order_id
        assert outbox is not None
        assert outbox.event_id == results[0].event_id
        assert outbox.published_at is not None
    finally:
        session.close()
        outgoing.close()
        producer.close()
        delete_consumer_group(servers, group)
        delete_topic(servers, target)
