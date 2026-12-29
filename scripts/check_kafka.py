"""Check that the Kafka broker is reachable."""

import sys

from shared.events.connection import (
    KafkaUnavailableError,
    bootstrap_servers_from_env,
    get_cluster_metadata,
)


def main() -> int:
    servers = bootstrap_servers_from_env()
    try:
        metadata = get_cluster_metadata(servers)
    except KafkaUnavailableError as exc:
        print(exc, file=sys.stderr)
        return 1

    print(f"Connected to Kafka at {servers}")
    for broker in metadata.brokers.values():
        print(f"  broker {broker.id}: {broker.host}:{broker.port}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
