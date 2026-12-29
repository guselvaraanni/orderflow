"""Create the Kafka topics used by OrderFlow. Safe to run more than once."""

import sys

from confluent_kafka import KafkaException

from shared.events.connection import (
    KafkaUnavailableError,
    bootstrap_servers_from_env,
    create_topics,
)
from shared.events.topics import (
    BUSINESS_TOPICS,
    DEFAULT_PARTITIONS,
    DEFAULT_REPLICATION_FACTOR,
)


def main() -> int:
    servers = bootstrap_servers_from_env()
    try:
        created = create_topics(servers, BUSINESS_TOPICS)
    except (KafkaUnavailableError, KafkaException, TimeoutError) as exc:
        print(f"Could not create topics: {exc}", file=sys.stderr)
        return 1

    for topic in BUSINESS_TOPICS:
        state = "created" if topic in created else "exists "
        print(f"{state}  {topic}")
    print(
        f"Partitions: {DEFAULT_PARTITIONS}, "
        f"replication factor: {DEFAULT_REPLICATION_FACTOR}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
