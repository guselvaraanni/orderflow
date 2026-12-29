import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[3]

load_dotenv(REPO_ROOT / ".env")

DB_SCHEMA = "order_service"


@dataclass(frozen=True)
class Settings:
    database_url: str
    log_level: str
    kafka_bootstrap_servers: str
    consumer_enabled: bool
    outbox_publisher_enabled: bool


def get_settings() -> Settings:
    database_url = os.getenv("ORDER_DATABASE_URL")
    if not database_url:
        raise RuntimeError(
            "ORDER_DATABASE_URL is not set. Copy .env.example to .env "
            "at the repository root and set your PostgreSQL URL."
        )
    return Settings(
        database_url=database_url,
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        consumer_enabled=os.getenv("ORDER_CONSUMER_ENABLED", "true").lower()
        in {"1", "true", "yes"},
        outbox_publisher_enabled=os.getenv(
            "ORDER_OUTBOX_PUBLISHER_ENABLED", "true"
        ).lower()
        in {"1", "true", "yes"},
    )
