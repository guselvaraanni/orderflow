import time
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from app.config import get_settings
from app.database import SessionLocal
from app.kafka.handlers import FinalOrderHandler
from app.models import Notification
from shared.events.connection import (
    KafkaUnavailableError,
    create_topics,
    delete_consumer_group,
    delete_topic,
    get_cluster_metadata,
)
from shared.events.consumer import EventConsumer
from shared.events.producer import EventProducer
from tests.test_notifications import confirmed


def consume_one(consumer: EventConsumer, handler) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if consumer.poll_once(handler, timeout=0.5):
            return
    pytest.fail("Timed out waiting for Kafka message")


def test_final_order_event_flows_through_kafka(db) -> None:
    servers = get_settings().kafka_bootstrap_servers
    try:
        get_cluster_metadata(servers, timeout=3.0)
    except KafkaUnavailableError:
        pytest.skip(f"Kafka is not running at {servers}")

    suffix = uuid4().hex[:8]
    source = f"orderflow.test.in.{suffix}"
    group = f"test-in-{suffix}"
    create_topics(servers, [source], partitions=1)

    producer = EventProducer(servers, client_id="notification-tests")
    incoming = EventConsumer(servers, group, [source])
    try:
        event = confirmed(701)
        producer.publish(source, event, key=701)
        consume_one(incoming, FinalOrderHandler(SessionLocal))

        db.expire_all()
        stored = db.scalar(select(Notification).where(Notification.order_id == 701))
        assert stored is not None
        assert stored.event_id == event.event_id
        assert stored.order_status == "CONFIRMED"
        assert db.scalar(select(func.count()).select_from(Notification)) == 1
    finally:
        incoming.close()
        producer.close()
        delete_consumer_group(servers, group)
        delete_topic(servers, source)
