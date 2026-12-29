"""Publish one test orders.created event and consume it.

The demo uses its own temporary topic, so test events are not left on the
real orders.created topic for the Inventory Service to pick up later.
"""

import sys
import time
from uuid import uuid4

from shared.events.connection import (
    KafkaUnavailableError,
    bootstrap_servers_from_env,
    create_topics,
    delete_consumer_group,
    delete_topic,
    get_cluster_metadata,
)
from shared.events.consumer import EventConsumer
from shared.events.envelope import EventEnvelope
from shared.events.producer import EventProducer, PublishError
from shared.events.topics import ORDERS_CREATED
from shared.logging.setup import configure_logging


def handle_event(event: EventEnvelope) -> None:
    order_id = event.payload["order_id"]
    items = event.payload["items"]
    print(
        f"Processed {event.event_type}: order_id={order_id}, "
        f"items={len(items)}, total={event.payload['total_amount']}"
    )


def main() -> int:
    configure_logging("kafka-demo")
    servers = bootstrap_servers_from_env()
    try:
        get_cluster_metadata(servers)
    except KafkaUnavailableError as exc:
        print(exc, file=sys.stderr)
        return 1

    topic = f"orderflow.demo.{uuid4().hex[:8]}"
    create_topics(servers, [topic])
    producer = EventProducer(servers, client_id="kafka-demo")
    consumer = EventConsumer(servers, "kafka-demo", [topic])

    event = EventEnvelope(
        event_type=ORDERS_CREATED,
        payload={
            "order_id": 1001,
            "customer_id": 42,
            "total_amount": "39.98",
            "items": [{"product_id": 7, "quantity": 2, "unit_price": "19.99"}],
        },
    )
    print(event.model_dump_json(indent=2))

    try:
        info = producer.publish(topic, event, key=event.payload["order_id"])
        print(f"Stored at partition {info.partition}, offset {info.offset}")

        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if consumer.poll_once(handle_event):
                return 0
        print("Timed out waiting for the test event", file=sys.stderr)
        return 1
    except PublishError as exc:
        print(exc, file=sys.stderr)
        return 1
    finally:
        consumer.close()
        producer.close()
        delete_consumer_group(servers, "kafka-demo")
        delete_topic(servers, topic)


if __name__ == "__main__":
    sys.exit(main())
