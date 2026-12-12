# Synopsis: The order event format: build, encode (JSON) and validate events.
#           Invalid messages raise InvalidEventError; the consumer sends them to the DLQ.

import json
import uuid


# Description: Raised for a message that can never be processed; it goes to the DLQ.
class InvalidEventError(ValueError):
    pass


REQUIRED_FIELDS = {"event_id": str, "user_id": str, "action": str, "amount": (int, float)}


# Description: Build a new order event with a random event_id.
def make_event(user_id: str, action: str, amount: float) -> dict:
    return {"event_id": str(uuid.uuid4()), "user_id": user_id, "action": action, "amount": amount}


# Description: Serialize an event to UTF-8 JSON for the Kafka message value.
def encode(event: dict) -> bytes:
    return json.dumps(event).encode("utf-8")


# Description: Decode and validate one message value.
def parse_event(raw: bytes | None) -> dict:
    # 1. Can it be read at all? (present, UTF-8, valid JSON object)
    if raw is None:
        raise InvalidEventError("empty message value")
    try:
        event = json.loads(raw.decode("utf-8"))
    except UnicodeDecodeError as err:
        raise InvalidEventError(f"not UTF-8: {err.reason}") from err
    except json.JSONDecodeError as err:
        raise InvalidEventError(f"not valid JSON: {err.msg}") from err
    if not isinstance(event, dict):
        raise InvalidEventError("JSON value is not an object")
    # 2. Does it have every required field, with the right type?
    for field, expected in REQUIRED_FIELDS.items():
        if field not in event:
            raise InvalidEventError(f"missing field: {field}")
        value = event[field]
        # bool is a subclass of int, so reject it explicitly
        if isinstance(value, bool) or not isinstance(value, expected):
            raise InvalidEventError(f"wrong type for field: {field}")
    # 3. The IDs are used as the duplicate check and the message key, so they can't be empty
    if not event["event_id"] or not event["user_id"]:
        raise InvalidEventError("event_id and user_id must not be empty")
    return event
