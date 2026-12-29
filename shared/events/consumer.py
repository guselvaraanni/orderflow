import logging
from collections.abc import Callable
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException

from shared.events.connection import base_config
from shared.events.envelope import EventEnvelope, deserialize_event

logger = logging.getLogger(__name__)

EventHandler = Callable[[EventEnvelope], None]


class EventConsumer:
    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        topics: list[str],
        consumer: Any | None = None,
    ) -> None:
        self.group_id = group_id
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

        # If either step raises, the offset stays uncommitted and Kafka
        # delivers this message again after a restart.
        event = deserialize_event(message.value())
        handler(event)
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
