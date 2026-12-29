import logging
import time
from collections.abc import Callable
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException

from shared.events.connection import base_config
from shared.events.envelope import EventEnvelope, deserialize_event

logger = logging.getLogger(__name__)

EventHandler = Callable[[EventEnvelope], None]
Sleeper = Callable[[float], None]

DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_BACKOFF_SECONDS = 0.5


class EventConsumer:
    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        topics: list[str],
        consumer: Any | None = None,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        backoff_seconds: float = DEFAULT_BACKOFF_SECONDS,
        sleeper: Sleeper | None = None,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if backoff_seconds < 0:
            raise ValueError("backoff_seconds cannot be negative")

        self.group_id = group_id
        self.max_attempts = max_attempts
        self.backoff_seconds = backoff_seconds
        self._sleeper = sleeper or time.sleep
        config = {
            **base_config(bootstrap_servers),
            "group.id": group_id,
            # Offsets are committed manually after the handler succeeds.
            "enable.auto.commit": False,
            # A new consumer group starts from the oldest retained message.
            "auto.offset.reset": "earliest",
        }
        self._consumer = consumer or Consumer(config)
        self._consumer.subscribe(topics)
        self._running = False
        logger.info("Consumer group=%s subscribed to %s", group_id, topics)

    def poll_once(self, handler: EventHandler, timeout: float = 1.0) -> bool:
        """Process at most one message. Returns True when one was handled."""
        message = self._consumer.poll(timeout)
        if message is None:
            return False

        error = message.error()
        if error is not None:
            if error.fatal():
                raise KafkaException(error)
            if error.code() != KafkaError._PARTITION_EOF:
                # Usually a temporary broker problem. The client reconnects.
                logger.warning("Kafka consumer warning: %s", error)
            return False

        logger.info(
            "Received group=%s topic=%s partition=%s offset=%s",
            self.group_id,
            message.topic(),
            message.partition(),
            message.offset(),
        )

        # Invalid JSON or a broken envelope cannot succeed on retry.
        # Dead-letter topics for those permanent failures come in Phase 6.2.
        event = deserialize_event(message.value())
        self._handle_with_retries(handler, event, message)
        # If handling raises, the offset stays uncommitted and Kafka
        # delivers this message again after a restart.
        self._consumer.commit(message=message, asynchronous=False)
        return True

    def _handle_with_retries(
        self, handler: EventHandler, event: EventEnvelope, message: Any
    ) -> None:
        for attempt in range(1, self.max_attempts + 1):
            try:
                handler(event)
                return
            except Exception:
                if attempt == self.max_attempts:
                    logger.error(
                        "Handler failed after %s attempts group=%s topic=%s "
                        "partition=%s offset=%s",
                        self.max_attempts,
                        self.group_id,
                        message.topic(),
                        message.partition(),
                        message.offset(),
                    )
                    raise
                delay = self.backoff_seconds * attempt
                logger.warning(
                    "Handler failed attempt=%s/%s group=%s topic=%s "
                    "partition=%s offset=%s; retrying in %.1fs",
                    attempt,
                    self.max_attempts,
                    self.group_id,
                    message.topic(),
                    message.partition(),
                    message.offset(),
                    delay,
                )
                if delay:
                    self._sleeper(delay)

    def run(self, handler: EventHandler, timeout: float = 1.0) -> None:
        self._running = True
        try:
            while self._running:
                self.poll_once(handler, timeout)
        finally:
            self.close()

    def stop(self) -> None:
        self._running = False

    def close(self) -> None:
        self._consumer.close()
        logger.info("Consumer group=%s closed", self.group_id)
