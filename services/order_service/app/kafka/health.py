import logging
from dataclasses import dataclass

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class KafkaHealth:
    reachable: bool
    brokers: list[str]


def check_kafka(bootstrap_servers: str, timeout: float = 3.0) -> KafkaHealth:
    """Ask Kafka for cluster metadata to confirm a broker answers."""
    config: dict[str, str | int] = {
        "bootstrap.servers": bootstrap_servers,
        "log_level": 0,
    }
    # Local Docker publishes Kafka on 127.0.0.1 only, and localhost also
    # resolves to IPv6 ::1, so prefer IPv4 for local brokers.
    if bootstrap_servers.split(":")[0] in {"localhost", "127.0.0.1"}:
        config["broker.address.family"] = "v4"

    admin = AdminClient(config)
    try:
        metadata = admin.list_topics(timeout=timeout)
    except KafkaException as exc:
        logger.error("Kafka health check failed for %s: %s", bootstrap_servers, exc)
        return KafkaHealth(reachable=False, brokers=[])

    brokers = [f"{broker.host}:{broker.port}" for broker in metadata.brokers.values()]
    return KafkaHealth(reachable=bool(brokers), brokers=brokers)
