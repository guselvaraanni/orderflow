from typing import Any

from shared.events.envelope import EventEnvelope
from shared.events.producer import DeliveryInfo, EventProducer
from shared.events.topics import dead_letter_topic


def raw_message_text(value: bytes | None) -> str | None:
    if value is None:
        return None
    return value.decode("utf-8", errors="replace")


def message_key(message: Any) -> str:
    key = message.key()
    if key is None:
        return "unknown"
    if isinstance(key, bytes):
        return key.decode("utf-8", errors="replace") or "unknown"
    return str(key)


def build_dead_letter_event(
    *,
    original_topic: str,
    original_partition: int,
    original_offset: int,
    consumer_group: str,
    retry_count: int,
    failure_reason: str,
    original_event: EventEnvelope | None,
    original_value: bytes | None,
) -> EventEnvelope:
    """Wrap a failed message so it can be inspected on a dead-letter topic."""
    topic = dead_letter_topic(original_topic)
    return EventEnvelope(
        event_type=topic,
        payload={
            "consumer_group": consumer_group,
            "retry_count": retry_count,
            "failure_reason": failure_reason,
            "original_topic": original_topic,
            "original_partition": original_partition,
            "original_offset": original_offset,
            "original_event": (
                original_event.model_dump(mode="json") if original_event else None
            ),
            "original_value": raw_message_text(original_value),
        },
    )


def publish_dead_letter(
    producer: EventProducer,
    message: Any,
    *,
    consumer_group: str,
    retry_count: int,
    failure_reason: str,
    original_event: EventEnvelope | None,
) -> DeliveryInfo:
    event = build_dead_letter_event(
        original_topic=message.topic(),
        original_partition=message.partition(),
        original_offset=message.offset(),
        consumer_group=consumer_group,
        retry_count=retry_count,
        failure_reason=failure_reason,
        original_event=original_event,
        original_value=message.value(),
    )
    return producer.publish(event.event_type, event, key=message_key(message))
