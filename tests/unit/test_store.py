# Synopsis: Unit tests for pipeline.store: a repeated event is detected, also after a restart.
#           Run: make test-unit

from pipeline.events import make_event
from pipeline.store import IdempotencyStore


# Description: record() is True the first time, False for the repeat; one order saved.
def test_first_delivery_is_processed_and_a_repeat_is_not(tmp_path):
    store = IdempotencyStore(str(tmp_path / "events.db"))
    event = make_event("user-1", "order_placed", 25.0)
    assert store.record(event) is True
    assert store.record(event) is False
    assert store.count_orders() == 1


# Description: A new store on the same file (a restarted consumer) still rejects the repeat.
def test_repeat_is_detected_after_a_restart(tmp_path):
    path = str(tmp_path / "events.db")
    event = make_event("user-2", "order_placed", 30.0)
    first = IdempotencyStore(path)
    assert first.record(event) is True
    first.close()
    second = IdempotencyStore(path)  # a new consumer process, same database
    assert second.record(event) is False
    assert second.count_orders() == 1
