import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError


class InvalidEventError(ValueError):
    """Raised when Kafka message bytes are not a valid OrderFlow event."""


class EventEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid4)
    event_type: str = Field(min_length=1)
    event_version: int = Field(default=1, ge=1)
    occurred_at: AwareDatetime = Field(default_factory=lambda: datetime.now(UTC))
    payload: dict[str, Any]


def serialize_event(event: EventEnvelope) -> bytes:
    """Convert an event to UTF-8 JSON bytes for Kafka."""
    return event.model_dump_json().encode("utf-8")


def deserialize_event(data: bytes | None) -> EventEnvelope:
    """Convert Kafka message bytes back into a validated event."""
    if not data:
        raise InvalidEventError("Message value is empty")
    try:
        raw = json.loads(data.decode("utf-8"))
    except UnicodeDecodeError as exc:
        raise InvalidEventError("Message value is not valid UTF-8") from exc
    except json.JSONDecodeError as exc:
        raise InvalidEventError("Message value is not valid JSON") from exc

    if not isinstance(raw, dict):
        raise InvalidEventError("Message value must be a JSON object")

    # Defaults are for producers. A received event must carry every field,
    # otherwise a missing event_id would silently become a new identity.
    missing = set(EventEnvelope.model_fields) - set(raw)
    if missing:
        raise InvalidEventError(f"Missing event fields: {', '.join(sorted(missing))}")

    try:
        return EventEnvelope.model_validate(raw)
    except ValidationError as exc:
        raise InvalidEventError(f"Invalid event: {exc.error_count()} error(s)") from exc


def encode_key(key: str | int) -> bytes:
    return str(key).encode("utf-8")
