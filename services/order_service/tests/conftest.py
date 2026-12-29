import os
from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.engine import make_url

SERVICE_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(SERVICE_ROOT.parents[1] / ".env")

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
if not TEST_DATABASE_URL:
    raise pytest.UsageError(
        "TEST_DATABASE_URL is not set. Create a separate PostgreSQL test "
        "database and set TEST_DATABASE_URL in .env."
    )

runtime_url = os.getenv("ORDER_DATABASE_URL")
if runtime_url and (
    make_url(runtime_url).database == make_url(TEST_DATABASE_URL).database
):
    raise pytest.UsageError(
        "TEST_DATABASE_URL must point to a different database than ORDER_DATABASE_URL."
    )

# Point the application at the test database before it is imported.
os.environ["ORDER_DATABASE_URL"] = TEST_DATABASE_URL
os.environ["ORDER_CONSUMER_ENABLED"] = "false"
os.environ["ORDER_OUTBOX_PUBLISHER_ENABLED"] = "false"

import httpx  # noqa: E402
from anyio.from_thread import start_blocking_portal  # noqa: E402
from sqlalchemy.orm import Session  # noqa: E402

from app.config import DB_SCHEMA  # noqa: E402
from app.database import SessionLocal, engine  # noqa: E402
from app.kafka.publisher import get_publisher  # noqa: E402
from app.main import app  # noqa: E402
from shared.events.envelope import EventEnvelope  # noqa: E402
from shared.events.producer import DeliveryInfo  # noqa: E402
from tests.client import ApiClient  # noqa: E402


@pytest.fixture(scope="session", autouse=True)
def migrated_database() -> Iterator[None]:
    config = Config(str(SERVICE_ROOT / "alembic.ini"))
    config.attributes["configure_logger"] = False
    command.upgrade(config, "head")
    yield
    engine.dispose()


@pytest.fixture(autouse=True)
def clean_tables() -> Iterator[None]:
    yield
    with engine.begin() as connection:
        connection.execute(
            text(
                f"TRUNCATE {DB_SCHEMA}.outbox_events, {DB_SCHEMA}.processed_events, "
                f"{DB_SCHEMA}.orders, {DB_SCHEMA}.order_items "
                "RESTART IDENTITY CASCADE"
            )
        )


class FakePublisher:
    def __init__(self) -> None:
        self.published: list[tuple[str, EventEnvelope, str | int]] = []
        self.error: Exception | None = None

    def publish(self, topic: str, event: EventEnvelope, key: str | int):
        if self.error is not None:
            raise self.error
        self.published.append((topic, event, key))
        return DeliveryInfo(topic, 0, len(self.published) - 1)


@pytest.fixture(autouse=True)
def publisher() -> Iterator[FakePublisher]:
    fake = FakePublisher()
    app.dependency_overrides[get_publisher] = lambda: fake
    yield fake
    app.dependency_overrides.pop(get_publisher, None)


@pytest.fixture(scope="session")
def client() -> Iterator[ApiClient]:
    transport = httpx.ASGITransport(app=app)
    http = httpx.AsyncClient(transport=transport, base_url="http://testserver")
    with start_blocking_portal() as portal:
        yield ApiClient(http, portal)
        portal.call(http.aclose)


@pytest.fixture
def db() -> Iterator[Session]:
    session = SessionLocal()
    try:
        yield session
    finally:
        session.close()


@pytest.fixture
def order_payload() -> dict:
    return {
        "customer_id": 42,
        "items": [
            {"product_id": 7, "quantity": 2, "unit_price": "19.99"},
            {"product_id": 9, "quantity": 1, "unit_price": "10.00"},
        ],
    }
