import logging
from dataclasses import dataclass
from threading import Lock
from typing import Any

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from shared.events.connection import base_config
from shared.events.envelope import EventEnvelope, encode_key, serialize_event

logger = logging.getLogger(__name__)


class PublishError(RuntimeError):
    """Raised when Kafka did not acknowledge an event."""


@dataclass(frozen=True)
class DeliveryInfo:
    topic: str
    partition: int
    offset: int


class EventProducer:
    def __init__(
        self,
        bootstrap_servers: str,
        client_id: str = "orderflow-producer",
        timeout: float = 10.0,
        producer: Any | None = None,
    ) -> None:
        self._timeout = timeout
        config = {
            **base_config(bootstrap_servers),
            "client.id": client_id,
            # Wait for every in-sync replica before treating a write as done.
            "acks": "all",
            # Stop broker-side duplicates caused by the client's own retries.
            "enable.idempotence": True,
            "message.timeout.ms": int(timeout * 1000),
        }
        self._producer = producer or Producer(config)
        # Publishing waits on flush, so one caller uses the client at a time.
        self._lock = Lock()

    def publish(self, topic: str, event: EventEnvelope, key: str | int) -> DeliveryInfo:
        """Publish one event and wait until Kafka acknowledges it."""
        with self._lock:
            return self._publish(topic, event, key)

    def _publish(
        self, topic: str, event: EventEnvelope, key: str | int
    ) -> DeliveryInfo:
        outcome: dict[str, Any] = {}

        def on_delivery(error: KafkaError | None, message: Message) -> None:
            outcome["error"] = error
            outcome["message"] = message

        try:
            self._producer.produce(
                topic,
                key=encode_key(key),
                value=serialize_event(event),
                on_delivery=on_delivery,
            )
        except (BufferError, KafkaException) as exc:
            raise PublishError(f"Could not queue event for {topic}: {exc}") from exc

        self._producer.flush(self._timeout + 1)

        if "message" not in outcome:
            self._producer.purge()
            self._producer.flush(1)
            raise PublishError(f"Timed out publishing event to {topic}")
        if outcome["error"] is not None:
            raise PublishError(
                f"Kafka rejected event for {topic}: {outcome['error']}"
            )

        message: Message = outcome["message"]
        info = DeliveryInfo(message.topic(), message.partition(), message.offset())
        logger.info(
            "Published %s event_id=%s topic=%s partition=%s offset=%s",
            event.event_type,
            event.event_id,
            info.topic,
            info.partition,
            info.offset,
        )
        return info

    def close(self) -> None:
        self._producer.flush(self._timeout)
