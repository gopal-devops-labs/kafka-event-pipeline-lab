# Synopsis: Unit tests for pipeline.events: round trip, unique event IDs, and each kind of
#           bad message rejected with a reason. Run: make test-unit

import json

import pytest

from pipeline.events import InvalidEventError, encode, make_event, parse_event


# Description: An event encoded and parsed back is unchanged.
def test_round_trip():
    event = make_event("user-1", "order_placed", 19.99)
    assert parse_event(encode(event)) == event


# Description: Two events built from the same values get different IDs.
def test_event_ids_are_unique():
    assert make_event("u", "a", 1)["event_id"] != make_event("u", "a", 1)["event_id"]


# Description: Each kind of bad message raises InvalidEventError with the expected reason.
@pytest.mark.parametrize(
    ("raw", "reason"),
    [
        (None, "empty message value"),
        (b"\xff\xfe", "not UTF-8"),
        (b"{corrupted_json: missing_quotes", "not valid JSON"),
        (b"[1, 2]", "not an object"),
        (
            json.dumps({"user_id": "u", "action": "a", "amount": 1}).encode(),
            "missing field: event_id",
        ),
        (
            json.dumps({"event_id": "e", "user_id": "u", "action": "a", "amount": "10"}).encode(),
            "wrong type for field: amount",
        ),
        (
            json.dumps({"event_id": "e", "user_id": "u", "action": "a", "amount": True}).encode(),
            "wrong type for field: amount",
        ),
        (
            json.dumps({"event_id": "", "user_id": "u", "action": "a", "amount": 1}).encode(),
            "must not be empty",
        ),
    ],
)
def test_invalid_events_are_rejected_with_a_reason(raw, reason):
    with pytest.raises(InvalidEventError, match=reason):
        parse_event(raw)
