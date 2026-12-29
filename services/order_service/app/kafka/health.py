import logging
from dataclasses import dataclass

from shared.events.connection import KafkaUnavailableError, get_cluster_metadata

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class KafkaHealth:
    reachable: bool
    brokers: list[str]


def check_kafka(bootstrap_servers: str, timeout: float = 3.0) -> KafkaHealth:
    """Ask Kafka for cluster metadata to confirm a broker answers."""
    try:
        metadata = get_cluster_metadata(bootstrap_servers, timeout=timeout)
    except KafkaUnavailableError as exc:
        logger.error("Kafka health check failed: %s", exc)
        return KafkaHealth(reachable=False, brokers=[])

    brokers = [f"{broker.host}:{broker.port}" for broker in metadata.brokers.values()]
    return KafkaHealth(reachable=True, brokers=brokers)
