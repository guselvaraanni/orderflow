import logging
import time
from collections.abc import Callable
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException

from shared.events.connection import base_config
from shared.events.dead_letter import publish_dead_letter
from shared.events.envelope import EventEnvelope, InvalidEventError, deserialize_event
from shared.events.producer import EventProducer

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
        dead_letter_producer: EventProducer | None = None,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if backoff_seconds < 0:
            raise ValueError("backoff_seconds cannot be negative")

        self.group_id = group_id
        self.max_attempts = max_attempts
        self.backoff_seconds = backoff_seconds
        self._sleeper = sleeper or time.sleep
        self._dead_letter_producer = dead_letter_producer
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

        try:
            event = deserialize_event(message.value())
        except InvalidEventError as exc:
            # Invalid JSON or a broken envelope cannot succeed on retry.
            return self._dead_letter_and_commit(
                message,
                retry_count=0,
                failure_reason=str(exc),
                original_event=None,
                error=exc,
            )

        try:
            self._handle_with_retries(handler, event, message)
        except Exception as exc:
            return self._dead_letter_and_commit(
                message,
                retry_count=self.max_attempts,
                failure_reason=str(exc),
                original_event=event,
                error=exc,
            )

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

    def _dead_letter_and_commit(
        self,
        message: Any,
        *,
        retry_count: int,
        failure_reason: str,
        original_event: EventEnvelope | None,
        error: Exception,
    ) -> bool:
        # Without a dead-letter producer, keep the old safety rule: raise
        # and leave the offset uncommitted.
        if self._dead_letter_producer is None:
            raise error

        # Commit only after the poison message is stored. If this publish
        # fails, the original offset stays uncommitted.
        info = publish_dead_letter(
            self._dead_letter_producer,
            message,
            consumer_group=self.group_id,
            retry_count=retry_count,
            failure_reason=failure_reason,
            original_event=original_event,
        )
        logger.error(
            "Published dead-letter event group=%s topic=%s partition=%s offset=%s",
            self.group_id,
            info.topic,
            info.partition,
            info.offset,
        )
        self._consumer.commit(message=message, asynchronous=False)
        return True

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
