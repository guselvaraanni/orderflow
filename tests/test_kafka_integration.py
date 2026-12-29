import time
from collections.abc import Iterator
from uuid import uuid4

import pytest

from shared.events.connection import (
    KafkaUnavailableError,
    bootstrap_servers_from_env,
    create_topics,
    delete_consumer_group,
    delete_topic,
    get_cluster_metadata,
)
from shared.events.consumer import EventConsumer
from shared.events.envelope import EventEnvelope, deserialize_event
from shared.events.producer import EventProducer
from shared.events.topics import dead_letter_topic

pytestmark = pytest.mark.integration

SERVERS = bootstrap_servers_from_env()


def make_event(order_id: int = 1001) -> EventEnvelope:
    return EventEnvelope(event_type="orders.created", payload={"order_id": order_id})


def consume_one(
    consumer: EventConsumer, handler, timeout: float = 30.0
) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if consumer.poll_once(handler, timeout=0.5):
            return True
    return False


@pytest.fixture(scope="module")
def broker() -> str:
    try:
        get_cluster_metadata(SERVERS, timeout=3.0)
    except KafkaUnavailableError:
        pytest.skip(f"Kafka is not running at {SERVERS}")
    return SERVERS


@pytest.fixture(scope="module")
def topic(broker: str) -> Iterator[str]:
    name = f"orderflow.test.{uuid4().hex[:8]}"
    assert create_topics(broker, [name], partitions=3) == [name]
    yield name
    delete_topic(broker, name)


@pytest.fixture
def producer(broker: str) -> Iterator[EventProducer]:
    event_producer = EventProducer(broker, client_id="orderflow-tests")
    yield event_producer
    event_producer.close()


def test_topic_has_requested_partitions(broker: str, topic: str) -> None:
    metadata = get_cluster_metadata(broker)

    assert len(metadata.topics[topic].partitions) == 3
    assert create_topics(broker, [topic]) == []


def test_same_key_uses_same_partition(topic: str, producer: EventProducer) -> None:
    first = producer.publish(topic, make_event(42), key=42)
    second = producer.publish(topic, make_event(42), key=42)

    assert first.partition == second.partition
    assert second.offset == first.offset + 1


def test_failed_event_is_redelivered_and_committed_once_handled(
    broker: str, topic: str, producer: EventProducer
) -> None:
    event = make_event(2002)
    producer.publish(topic, event, key=2002)
    group = f"test-{uuid4().hex[:8]}"

    def fail_on_event(received: EventEnvelope) -> None:
        if received.event_id == event.event_id:
            raise RuntimeError("simulated processing failure")

    first = EventConsumer(broker, group, [topic], backoff_seconds=0)
    try:
        with pytest.raises(RuntimeError):
            while consume_one(first, fail_on_event):
                pass
    finally:
        first.close()

    seen: list[EventEnvelope] = []
    second = EventConsumer(broker, group, [topic])
    try:
        while event not in seen:
            assert consume_one(second, seen.append)
        while consume_one(second, seen.append, timeout=2.0):
            pass
    finally:
        second.close()

    third = EventConsumer(broker, group, [topic])
    try:
        assert consume_one(third, seen.append, timeout=6.0) is False
    finally:
        third.close()
        delete_consumer_group(broker, group)


def test_failed_event_is_published_to_dead_letter_topic(
    broker: str, producer: EventProducer
) -> None:
    topic = f"orderflow.test.{uuid4().hex[:8]}"
    dlq = dead_letter_topic(topic)
    assert create_topics(broker, [topic, dlq], partitions=1) == [topic, dlq]
    event = make_event(3003)
    producer.publish(topic, event, key=3003)
    group = f"test-{uuid4().hex[:8]}"
    dlq_group = f"dlq-{uuid4().hex[:8]}"
    consumer = EventConsumer(
        broker, group, [topic], backoff_seconds=0, dead_letter_producer=producer
    )

    def fail(_: EventEnvelope) -> None:
        raise RuntimeError("simulated processing failure")

    try:
        assert consume_one(consumer, fail)
    finally:
        consumer.close()

    seen: list[EventEnvelope] = []
    dlq_consumer = EventConsumer(broker, dlq_group, [dlq], backoff_seconds=0)
    replay = EventConsumer(broker, group, [topic], backoff_seconds=0)
    try:
        assert consume_one(dlq_consumer, seen.append)
        dead_letter = seen[0]
        assert dead_letter.event_type == dlq
        assert dead_letter.payload["consumer_group"] == group
        assert dead_letter.payload["retry_count"] == 3
        assert dead_letter.payload["original_event"]["event_id"] == str(event.event_id)
        restored = deserialize_event(
            dead_letter.payload["original_value"].encode("utf-8")
        )
        assert restored.event_id == event.event_id

        # The original offset was committed after the dead-letter publish.
        assert consume_one(replay, lambda _: None, timeout=3.0) is False
    finally:
        dlq_consumer.close()
        replay.close()
        delete_consumer_group(broker, group)
        delete_consumer_group(broker, dlq_group)
        delete_topic(broker, topic)
        delete_topic(broker, dlq)


def test_consumer_continues_after_dead_letter(
    broker: str, producer: EventProducer
) -> None:
    topic = f"orderflow.test.{uuid4().hex[:8]}"
    dlq = dead_letter_topic(topic)
    assert create_topics(broker, [topic, dlq], partitions=1) == [topic, dlq]
    poison = make_event(4004)
    good = make_event(4005)
    producer.publish(topic, poison, key=4004)
    producer.publish(topic, good, key=4005)
    group = f"test-{uuid4().hex[:8]}"
    handled: list[EventEnvelope] = []

    def handler(received: EventEnvelope) -> None:
        if received.event_id == poison.event_id:
            raise RuntimeError("simulated processing failure")
        handled.append(received)

    consumer = EventConsumer(
        broker, group, [topic], backoff_seconds=0, dead_letter_producer=producer
    )
    try:
        assert consume_one(consumer, handler)
        assert consume_one(consumer, handler)
    finally:
        consumer.close()
        delete_consumer_group(broker, group)
        delete_topic(broker, topic)
        delete_topic(broker, dlq)

    assert [event.event_id for event in handled] == [good.event_id]
