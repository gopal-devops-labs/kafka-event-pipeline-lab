# Synopsis: Unit tests for the consumer's handle() decisions, using fake Kafka objects
#           (no broker needed). Run: make test-unit

import pytest

from pipeline.consumer import DLQ, DUPLICATE, PROCESSED, dlq_headers, handle
from pipeline.events import encode, make_event
from pipeline.store import IdempotencyStore


# Description: Stands in for a Kafka Message, with only the methods handle() uses.
class FakeMessage:
    # Description: Store the values the fake message returns.
    def __init__(self, value, key=b"user-1", partition=2, offset=41):
        self._value, self._key, self._partition, self._offset = value, key, partition, offset

    # Description: Return the message value.
    def value(self):
        return self._value

    # Description: Return the message key.
    def key(self):
        return self._key

    # Description: Return the topic name.
    def topic(self):
        return "user-events"

    # Description: Return the partition number.
    def partition(self):
        return self._partition

    # Description: Return the offset.
    def offset(self):
        return self._offset


# Description: Stands in for the DLQ producer; records messages instead of sending.
class FakeProducer:
    # Description: Start with no recorded messages.
    def __init__(self, unflushed=0):
        self.sent = []
        self.unflushed = unflushed

    # Description: Record the message instead of sending it.
    def produce(self, topic, key=None, value=None, headers=None):
        self.sent.append({"topic": topic, "key": key, "value": value, "headers": dict(headers)})

    # Description: Pretend to wait for delivery.
    def flush(self, timeout=None):
        return self.unflushed


# Description: Fixture: a fresh idempotency store in a temporary file.
@pytest.fixture
def store(tmp_path):
    s = IdempotencyStore(str(tmp_path / "events.db"))
    yield s
    s.close()


# Description: First delivery is processed, the second is a duplicate; nothing goes to the DLQ.
def test_valid_event_is_processed_once(store):
    msg = FakeMessage(encode(make_event("user-1", "order_placed", 10.0)))
    dlq = FakeProducer()
    assert handle(msg, store, dlq, "user-events-dlq") == PROCESSED
    assert handle(msg, store, dlq, "user-events-dlq") == DUPLICATE
    assert dlq.sent == []


# Description: Bad JSON goes to the DLQ unchanged, with partition, offset and reason headers.
def test_malformed_message_goes_to_the_dlq_with_its_origin(store):
    msg = FakeMessage(b"{not json", partition=1, offset=7)
    dlq = FakeProducer()
    assert handle(msg, store, dlq, "user-events-dlq") == DLQ
    [sent] = dlq.sent
    assert sent["topic"] == "user-events-dlq"
    assert sent["value"] == b"{not json"
    assert sent["headers"]["original_partition"] == b"1"
    assert sent["headers"]["original_offset"] == b"7"
    assert sent["headers"]["error_reason"].startswith(b"not valid JSON")
    assert store.count_orders() == 0


# Description: An unconfirmed DLQ write raises RuntimeError, so the offset is never committed.
def test_unconfirmed_dlq_write_stops_before_the_commit(store):
    msg = FakeMessage(b"{not json")
    with pytest.raises(RuntimeError, match="not committing"):
        handle(msg, store, FakeProducer(unflushed=1), "user-events-dlq")


# Description: dlq_headers() returns the original topic, partition, offset, reason.
def test_dlq_headers():
    headers = dict(dlq_headers(FakeMessage(b"x", partition=0, offset=3), "bad"))
    assert headers == {
        "original_topic": b"user-events",
        "original_partition": b"0",
        "original_offset": b"3",
        "error_reason": b"bad",
    }
