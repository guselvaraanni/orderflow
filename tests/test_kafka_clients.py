from collections.abc import Iterator
from unittest.mock import MagicMock

import pytest
from confluent_kafka import KafkaError, KafkaException

from shared.events.connection import (
    KafkaUnavailableError,
    base_config,
    get_cluster_metadata,
)
from shared.events.consumer import EventConsumer
from shared.events.envelope import EventEnvelope, InvalidEventError, serialize_event
from shared.events.producer import DeliveryInfo, EventProducer, PublishError

UNREACHABLE = "127.0.0.1:1"


def make_event() -> EventEnvelope:
    return EventEnvelope(event_type="orders.created", payload={"order_id": 1001})


def make_message(value: bytes | None, error: KafkaError | None = None) -> MagicMock:
    message = MagicMock()
    message.value.return_value = value
    message.error.return_value = error
    message.topic.return_value = "orders.created"
    message.partition.return_value = 0
    message.offset.return_value = 5
    message.key.return_value = b"1001"
    return message


@pytest.fixture
def raw_consumer() -> MagicMock:
    return MagicMock()


@pytest.fixture
def consumer(raw_consumer: MagicMock) -> Iterator[EventConsumer]:
    yield EventConsumer(
        "localhost:9092",
        "test-group",
        ["orders.created"],
        raw_consumer,
        backoff_seconds=0,
    )


def test_local_broker_uses_ipv4() -> None:
    assert base_config("localhost:9092")["broker.address.family"] == "v4"
    assert "broker.address.family" not in base_config("kafka.internal:9092")


def test_retry_settings_must_be_valid(raw_consumer: MagicMock) -> None:
    with pytest.raises(ValueError, match="max_attempts"):
        EventConsumer(
            "localhost:9092",
            "test-group",
            ["orders.created"],
            raw_consumer,
            max_attempts=0,
        )
    with pytest.raises(ValueError, match="backoff_seconds"):
        EventConsumer(
            "localhost:9092",
            "test-group",
            ["orders.created"],
            raw_consumer,
            backoff_seconds=-1,
        )


def test_offset_is_committed_after_handler(
    consumer: EventConsumer, raw_consumer: MagicMock
) -> None:
    event = make_event()
    message = make_message(serialize_event(event))
    raw_consumer.poll.return_value = message
    handled: list[EventEnvelope] = []

    def handler(received: EventEnvelope) -> None:
        raw_consumer.commit.assert_not_called()
        handled.append(received)

    assert consumer.poll_once(handler) is True
    assert handled == [event]
    raw_consumer.commit.assert_called_once_with(message=message, asynchronous=False)


def test_failed_handler_does_not_commit(
    consumer: EventConsumer, raw_consumer: MagicMock
) -> None:
    raw_consumer.poll.return_value = make_message(serialize_event(make_event()))
    handler = MagicMock(side_effect=RuntimeError("database write failed"))

    with pytest.raises(RuntimeError):
        consumer.poll_once(handler)
    assert handler.call_count == 3
    raw_consumer.commit.assert_not_called()


def test_handler_is_retried_until_it_succeeds(
    consumer: EventConsumer, raw_consumer: MagicMock
) -> None:
    event = make_event()
    message = make_message(serialize_event(event))
    raw_consumer.poll.return_value = message
    attempts = {"count": 0}

    def handler(received: EventEnvelope) -> None:
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise RuntimeError("database temporarily unavailable")
        assert received == event

    assert consumer.poll_once(handler) is True
    assert attempts["count"] == 3
    raw_consumer.commit.assert_called_once_with(message=message, asynchronous=False)


def test_retry_waits_with_backoff(raw_consumer: MagicMock) -> None:
    delays: list[float] = []
    consumer = EventConsumer(
        "localhost:9092",
        "test-group",
        ["orders.created"],
        raw_consumer,
        backoff_seconds=0.5,
        sleeper=delays.append,
    )
    raw_consumer.poll.return_value = make_message(serialize_event(make_event()))

    def handler(_: EventEnvelope) -> None:
        raise RuntimeError("database write failed")

    with pytest.raises(RuntimeError):
        consumer.poll_once(handler)
    assert delays == [0.5, 1.0]
    raw_consumer.commit.assert_not_called()


def test_invalid_message_does_not_commit(
    consumer: EventConsumer, raw_consumer: MagicMock
) -> None:
    raw_consumer.poll.return_value = make_message(b"not json")
    handler = MagicMock()

    with pytest.raises(InvalidEventError):
        consumer.poll_once(handler)
    handler.assert_not_called()
    raw_consumer.commit.assert_not_called()
    raw_consumer.poll.assert_called_once()


def test_failed_handler_is_copied_to_dead_letter_topic(
    raw_consumer: MagicMock,
) -> None:
    event = make_event()
    raw_consumer.poll.return_value = make_message(serialize_event(event))
    producer = MagicMock()
    producer.publish.return_value = DeliveryInfo("orders.created.dlq", 0, 0)
    consumer = EventConsumer(
        "localhost:9092",
        "test-group",
        ["orders.created"],
        raw_consumer,
        backoff_seconds=0,
        dead_letter_producer=producer,
    )

    def handler(_: EventEnvelope) -> None:
        raise RuntimeError("database write failed")

    assert consumer.poll_once(handler) is True

    producer.publish.assert_called_once()
    topic, dead_letter, key = (
        producer.publish.call_args.args[0],
        producer.publish.call_args.args[1],
        producer.publish.call_args.kwargs["key"],
    )
    assert topic == "orders.created.dlq"
    assert key == "1001"
    assert dead_letter.event_type == "orders.created.dlq"
    assert dead_letter.payload["consumer_group"] == "test-group"
    assert dead_letter.payload["retry_count"] == 3
    assert dead_letter.payload["failure_reason"] == "database write failed"
    assert dead_letter.payload["original_event"]["event_id"] == str(event.event_id)
    raw_consumer.commit.assert_called_once()


def test_invalid_message_is_copied_to_dead_letter_topic(
    raw_consumer: MagicMock,
) -> None:
    raw_consumer.poll.return_value = make_message(b"not json")
    producer = MagicMock()
    producer.publish.return_value = DeliveryInfo("orders.created.dlq", 0, 0)
    consumer = EventConsumer(
        "localhost:9092",
        "test-group",
        ["orders.created"],
        raw_consumer,
        backoff_seconds=0,
        dead_letter_producer=producer,
    )
    handler = MagicMock()

    assert consumer.poll_once(handler) is True

    handler.assert_not_called()
    producer.publish.assert_called_once()
    dead_letter = producer.publish.call_args.args[1]
    assert dead_letter.payload["retry_count"] == 0
    assert dead_letter.payload["original_event"] is None
    assert dead_letter.payload["original_value"] == "not json"
    raw_consumer.commit.assert_called_once()


def test_failed_dead_letter_publish_does_not_commit(
    raw_consumer: MagicMock,
) -> None:
    raw_consumer.poll.return_value = make_message(serialize_event(make_event()))
    producer = MagicMock()
    producer.publish.side_effect = PublishError("broker unavailable")
    consumer = EventConsumer(
        "localhost:9092",
        "test-group",
        ["orders.created"],
        raw_consumer,
        backoff_seconds=0,
        dead_letter_producer=producer,
    )

    def handler(_: EventEnvelope) -> None:
        raise RuntimeError("database write failed")

    with pytest.raises(PublishError, match="broker unavailable"):
        consumer.poll_once(handler)
    raw_consumer.commit.assert_not_called()


def test_successful_handler_does_not_publish_dead_letter(
    raw_consumer: MagicMock,
) -> None:
    event = make_event()
    raw_consumer.poll.return_value = make_message(serialize_event(event))
    producer = MagicMock()
    consumer = EventConsumer(
        "localhost:9092",
        "test-group",
        ["orders.created"],
        raw_consumer,
        backoff_seconds=0,
        dead_letter_producer=producer,
    )

    assert consumer.poll_once(lambda _: None) is True
    producer.publish.assert_not_called()
    raw_consumer.commit.assert_called_once()


def test_empty_poll(consumer: EventConsumer, raw_consumer: MagicMock) -> None:
    raw_consumer.poll.return_value = None

    assert consumer.poll_once(MagicMock()) is False


def test_temporary_consumer_error_is_tolerated(
    consumer: EventConsumer, raw_consumer: MagicMock
) -> None:
    error = KafkaError(KafkaError._ALL_BROKERS_DOWN)
    raw_consumer.poll.return_value = make_message(None, error)

    assert consumer.poll_once(MagicMock()) is False


def test_fatal_consumer_error_is_raised(
    consumer: EventConsumer, raw_consumer: MagicMock
) -> None:
    error = KafkaError(KafkaError._FATAL, fatal=True)
    raw_consumer.poll.return_value = make_message(None, error)

    with pytest.raises(KafkaException):
        consumer.poll_once(MagicMock())


def test_producer_reports_delivery_error() -> None:
    raw_producer = MagicMock()

    def produce(topic: str, key: bytes, value: bytes, on_delivery) -> None:
        on_delivery(KafkaError(KafkaError._MSG_TIMED_OUT), make_message(value))

    raw_producer.produce.side_effect = produce
    producer = EventProducer("localhost:9092", producer=raw_producer)

    with pytest.raises(PublishError):
        producer.publish("orders.created", make_event(), key=1001)


def test_producer_reports_full_buffer() -> None:
    raw_producer = MagicMock()
    raw_producer.produce.side_effect = BufferError("queue full")
    producer = EventProducer("localhost:9092", producer=raw_producer)

    with pytest.raises(PublishError):
        producer.publish("orders.created", make_event(), key=1001)


def test_producer_times_out_without_callback() -> None:
    raw_producer = MagicMock()
    producer = EventProducer("localhost:9092", producer=raw_producer)

    with pytest.raises(PublishError, match="Timed out"):
        producer.publish("orders.created", make_event(), key=1001)
    raw_producer.purge.assert_called_once()


def test_unreachable_broker_is_reported() -> None:
    with pytest.raises(KafkaUnavailableError):
        get_cluster_metadata(UNREACHABLE, timeout=1.0)


def test_publish_to_unreachable_broker_fails() -> None:
    producer = EventProducer(UNREACHABLE, timeout=1.0)

    with pytest.raises(PublishError):
        producer.publish("orders.created", make_event(), key=1001)
