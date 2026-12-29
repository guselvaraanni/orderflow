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

runtime_url = os.getenv("PAYMENT_DATABASE_URL")
if runtime_url and (
    make_url(runtime_url).database == make_url(TEST_DATABASE_URL).database
):
    raise pytest.UsageError(
        "TEST_DATABASE_URL must point to a different database than "
        "PAYMENT_DATABASE_URL."
    )

# Point the application at the test database before it is imported.
os.environ["PAYMENT_DATABASE_URL"] = TEST_DATABASE_URL
os.environ["PAYMENT_CONSUMER_ENABLED"] = "false"
os.environ["PAYMENT_SIMULATION_MODE"] = "success"
os.environ["PAYMENT_SIMULATION_MAX_AMOUNT"] = "1000.00"
os.environ["PAYMENT_SIMULATION_FAILURE_RATE"] = "0.2"

import httpx  # noqa: E402
from anyio.from_thread import start_blocking_portal  # noqa: E402
from sqlalchemy.orm import Session  # noqa: E402

from app.config import DB_SCHEMA  # noqa: E402
from app.database import SessionLocal, engine  # noqa: E402
from app.main import app  # noqa: E402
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
                f"TRUNCATE {DB_SCHEMA}.processed_events, {DB_SCHEMA}.payments "
                "RESTART IDENTITY CASCADE"
            )
        )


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
