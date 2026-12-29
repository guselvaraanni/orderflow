import random
from collections.abc import Callable
from decimal import Decimal

from app.config import SimulationSettings

SIMULATED_DECLINE = "simulated_decline"
AMOUNT_LIMIT_EXCEEDED = "simulated_amount_limit_exceeded"


class PaymentSimulator:
    """Decides the outcome of a fake payment entirely in memory."""

    def __init__(
        self,
        settings: SimulationSettings,
        random_value: Callable[[], float] = random.random,
    ) -> None:
        self._settings = settings
        self._random_value = random_value

    def failure_reason(self, amount: Decimal) -> str | None:
        """Return None for a success, or the reason for a simulated failure."""
        mode = self._settings.mode
        if mode == "success":
            return None
        if mode == "failure":
            return SIMULATED_DECLINE
        if mode == "limit":
            return AMOUNT_LIMIT_EXCEEDED if amount > self._settings.max_amount else None
        if self._random_value() < self._settings.failure_rate:
            return SIMULATED_DECLINE
        return None
