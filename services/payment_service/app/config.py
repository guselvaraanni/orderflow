import os
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Literal, cast

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[3]

load_dotenv(REPO_ROOT / ".env")

DB_SCHEMA = "payment_service"
CONSUMER_GROUP = "payment-service"

SimulationMode = Literal["success", "failure", "limit", "random"]
SIMULATION_MODES = ("success", "failure", "limit", "random")


@dataclass(frozen=True)
class SimulationSettings:
    mode: SimulationMode = "success"
    max_amount: Decimal = Decimal("1000.00")
    failure_rate: float = 0.2


@dataclass(frozen=True)
class Settings:
    database_url: str
    log_level: str
    kafka_bootstrap_servers: str
    consumer_enabled: bool
    simulation: SimulationSettings


def get_simulation_settings() -> SimulationSettings:
    mode = os.getenv("PAYMENT_SIMULATION_MODE", "success").strip().lower()
    if mode not in SIMULATION_MODES:
        raise RuntimeError(
            f"PAYMENT_SIMULATION_MODE must be one of: {', '.join(SIMULATION_MODES)}"
        )

    try:
        max_amount = Decimal(os.getenv("PAYMENT_SIMULATION_MAX_AMOUNT", "1000.00"))
        failure_rate = float(os.getenv("PAYMENT_SIMULATION_FAILURE_RATE", "0.2"))
    except (InvalidOperation, ValueError) as exc:
        raise RuntimeError("Payment simulation settings must be numbers") from exc

    if not max_amount.is_finite() or max_amount <= 0:
        raise RuntimeError("PAYMENT_SIMULATION_MAX_AMOUNT must be greater than 0")
    if not 0.0 <= failure_rate <= 1.0:
        raise RuntimeError("PAYMENT_SIMULATION_FAILURE_RATE must be between 0 and 1")

    return SimulationSettings(cast(SimulationMode, mode), max_amount, failure_rate)


def get_settings() -> Settings:
    database_url = os.getenv("PAYMENT_DATABASE_URL")
    if not database_url:
        raise RuntimeError(
            "PAYMENT_DATABASE_URL is not set. Add it to .env at the "
            "repository root using .env.example as a guide."
        )
    return Settings(
        database_url=database_url,
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        consumer_enabled=os.getenv("PAYMENT_CONSUMER_ENABLED", "true").lower()
        in {"1", "true", "yes"},
        simulation=get_simulation_settings(),
    )
