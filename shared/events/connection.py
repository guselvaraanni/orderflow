import os
from pathlib import Path

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, ClusterMetadata, NewTopic
from dotenv import load_dotenv

from shared.events.topics import DEFAULT_PARTITIONS, DEFAULT_REPLICATION_FACTOR

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"

load_dotenv(REPO_ROOT / ".env")


class KafkaUnavailableError(RuntimeError):
    """Raised when no Kafka broker can be reached."""


def bootstrap_servers_from_env() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS)


def base_config(bootstrap_servers: str) -> dict[str, str | int | bool]:
    config: dict[str, str | int | bool] = {
        "bootstrap.servers": bootstrap_servers,
        "log_level": 0,
    }
    # Local Docker publishes Kafka on 127.0.0.1 only, and localhost also
    # resolves to IPv6 ::1, so prefer IPv4 for local brokers.
    if bootstrap_servers.split(":")[0] in {"localhost", "127.0.0.1"}:
        config["broker.address.family"] = "v4"
    return config


def create_admin(bootstrap_servers: str) -> AdminClient:
    return AdminClient(base_config(bootstrap_servers))


def get_cluster_metadata(
    bootstrap_servers: str, timeout: float = 5.0, admin: AdminClient | None = None
) -> ClusterMetadata:
    admin = admin or create_admin(bootstrap_servers)
    try:
        metadata = admin.list_topics(timeout=timeout)
    except KafkaException as exc:
        raise KafkaUnavailableError(
            f"Kafka is not reachable at {bootstrap_servers}: {exc}"
        ) from exc
    if not metadata.brokers:
        raise KafkaUnavailableError(f"No Kafka brokers found at {bootstrap_servers}")
    return metadata


def create_topics(
    bootstrap_servers: str,
    topics: list[str] | tuple[str, ...],
    partitions: int = DEFAULT_PARTITIONS,
    replication_factor: int = DEFAULT_REPLICATION_FACTOR,
    timeout: float = 10.0,
) -> list[str]:
    """Create any missing topics. Returns the names that were newly created."""
    admin = create_admin(bootstrap_servers)
    existing = get_cluster_metadata(bootstrap_servers, timeout, admin).topics
    missing = [topic for topic in topics if topic not in existing]
    if not missing:
        return []

    futures = admin.create_topics(
        [
            NewTopic(
                topic, num_partitions=partitions, replication_factor=replication_factor
            )
            for topic in missing
        ],
        operation_timeout=timeout,
        request_timeout=timeout,
    )

    created: list[str] = []
    for topic, future in futures.items():
        try:
            future.result(timeout=timeout + 5)
            created.append(topic)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    return created


def delete_consumer_group(bootstrap_servers: str, group_id: str) -> None:
    admin = create_admin(bootstrap_servers)
    future = admin.delete_consumer_groups([group_id], request_timeout=10.0)[group_id]
    try:
        future.result(timeout=15)
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.GROUP_ID_NOT_FOUND:
            raise


def delete_topic(bootstrap_servers: str, topic: str, timeout: float = 10.0) -> None:
    admin = create_admin(bootstrap_servers)
    futures = admin.delete_topics(
        [topic], operation_timeout=timeout, request_timeout=timeout
    )
    futures[topic].result(timeout=timeout + 5)
