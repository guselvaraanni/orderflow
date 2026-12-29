ORDERS_CREATED = "orders.created"
INVENTORY_RESERVED = "inventory.reserved"
INVENTORY_REJECTED = "inventory.rejected"
INVENTORY_RELEASE = "inventory.release"
PAYMENTS_COMPLETED = "payments.completed"
PAYMENTS_FAILED = "payments.failed"
ORDERS_CONFIRMED = "orders.confirmed"
ORDERS_CANCELLED = "orders.cancelled"

BUSINESS_TOPICS: tuple[str, ...] = (
    ORDERS_CREATED,
    INVENTORY_RESERVED,
    INVENTORY_REJECTED,
    INVENTORY_RELEASE,
    PAYMENTS_COMPLETED,
    PAYMENTS_FAILED,
    ORDERS_CONFIRMED,
    ORDERS_CANCELLED,
)

DEFAULT_PARTITIONS = 3
DEFAULT_REPLICATION_FACTOR = 1


def dead_letter_topic(topic: str) -> str:
    """Return the dead-letter topic for one business topic."""
    return f"{topic}.dlq"


DEAD_LETTER_TOPICS: tuple[str, ...] = tuple(
    dead_letter_topic(topic) for topic in BUSINESS_TOPICS
)
ALL_TOPICS: tuple[str, ...] = BUSINESS_TOPICS + DEAD_LETTER_TOPICS
