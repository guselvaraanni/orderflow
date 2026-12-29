import json

import pytest

from shared.events.envelope import (
    EventEnvelope,
    InvalidEventError,
    deserialize_event,
    encode_key,
    serialize_event,
)


def make_event() -> EventEnvelope:
    return EventEnvelope(event_type="orders.created", payload={"order_id": 1001})


def test_serialized_event_has_common_fields() -> None:
    data = json.loads(serialize_event(make_event()))

    assert set(data) == {
        "event_id",
        "event_type",
        "event_version",
        "occurred_at",
        "payload",
    }
    assert data["event_version"] == 1
    assert data["payload"] == {"order_id": 1001}


def test_round_trip() -> None:
    event = make_event()

    assert deserialize_event(serialize_event(event)) == event


def test_each_event_gets_a_new_id() -> None:
    assert make_event().event_id != make_event().event_id


def test_key_is_bytes() -> None:
    assert encode_key(1001) == b"1001"


@pytest.mark.parametrize(
    "data",
    [
        None,
        b"",
        b"not json",
        b"\xff\xfe",
        b"{}",
        b'{"event_type": "orders.created", "payload": "text"}',
        b'{"event_type": "orders.created", "event_version": 0, "payload": {}}',
    ],
)
def test_invalid_message_is_rejected(data: bytes | None) -> None:
    with pytest.raises(InvalidEventError):
        deserialize_event(data)


@pytest.mark.parametrize(
    ("field", "value"),
    [("payload", "text"), ("event_version", 0), ("event_id", "abc")],
)
def test_invalid_field_is_rejected(field: str, value: object) -> None:
    data = json.loads(serialize_event(make_event()))
    data[field] = value

    with pytest.raises(InvalidEventError):
        deserialize_event(json.dumps(data).encode())


def test_missing_event_id_is_rejected() -> None:
    data = json.loads(serialize_event(make_event()))
    del data["event_id"]

    with pytest.raises(InvalidEventError, match="event_id"):
        deserialize_event(json.dumps(data).encode())
