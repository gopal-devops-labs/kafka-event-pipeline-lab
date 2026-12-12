# Synopsis: End-to-end tests against the 3-broker cluster; each test uses its own topics.
#           CI runs them with 3 brokers, then with one broker stopped.
#           Run: make up && make test-int

import os
import uuid

import pytest
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic

from pipeline import consumer, producer
from pipeline.config import Settings

pytestmark = pytest.mark.integration

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094")


# Description: Fixture: create unique topics and a group for one test, delete them after.
@pytest.fixture
def settings(tmp_path):
    # Testing: unique names, so tests never read each other's messages and can be rerun
    run_id = uuid.uuid4().hex[:8]
    s = Settings(
        bootstrap_servers=BOOTSTRAP,
        topic=f"it-events-{run_id}",
        dlq_topic=f"it-events-dlq-{run_id}",
        group_id=f"it-group-{run_id}",
        db_path=str(tmp_path / "events.db"),
    )
    # Same layout as the real topics: 3 partitions (DLQ: 1), 3 replicas, min ISR 2
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    topics = [
        NewTopic(
            s.topic, num_partitions=3, replication_factor=3, config={"min.insync.replicas": "2"}
        ),
        NewTopic(
            s.dlq_topic, num_partitions=1, replication_factor=3, config={"min.insync.replicas": "2"}
        ),
    ]
    for future in admin.create_topics(topics, operation_timeout=30).values():
        future.result()
    yield s  # the test runs here; the topics are deleted afterwards
    for future in admin.delete_topics([s.topic, s.dlq_topic], operation_timeout=30).values():
        future.result()


# Description: Read a topic from the start with a throwaway consumer group.
def read_all(settings, topic, expected, timeout=30.0):
    c = Consumer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": f"reader-{uuid.uuid4().hex[:8]}",  # new group: reads from the start
            "auto.offset.reset": "earliest",
        }
    )
    c.subscribe([topic])
    messages = []
    try:
        for _ in range(int(timeout)):
            msg = c.poll(1.0)
            if msg is not None and not msg.error():
                messages.append(msg)
            if len(messages) >= expected:
                break
    finally:
        c.close()
    return messages


# Description: 8 messages end as 6 processed, 1 duplicate, 1 DLQ with origin headers.
def test_end_to_end_processed_duplicate_and_dlq(settings):
    # 6 events + 1 duplicate + 1 malformed message = 8 messages
    tracker = producer.run(settings, users=3, events=6, duplicate=True, poison=True)
    assert tracker.failed == []
    assert tracker.delivered == 8

    counts = consumer.run(settings, max_messages=8, idle_timeout=30)
    assert counts == {consumer.PROCESSED: 6, consumer.DUPLICATE: 1, consumer.DLQ: 1}

    # The DLQ copy must say where it came from and why it failed
    [dead] = read_all(settings, settings.dlq_topic, expected=1)
    headers = dict(dead.headers())
    assert headers["original_topic"] == settings.topic.encode()
    assert headers["error_reason"].startswith(b"not valid JSON")


# Description: Every event of one user lands on the same partition.
def test_same_user_always_lands_on_the_same_partition(settings):
    producer.run(settings, users=2, events=10, duplicate=False, poison=False)
    # Collect the partitions each key (user) was written to; each user must have exactly one
    partitions_by_user = {}
    for msg in read_all(settings, settings.topic, expected=10):
        partitions_by_user.setdefault(msg.key(), set()).add(msg.partition())
    assert len(partitions_by_user) == 2
    assert all(len(p) == 1 for p in partitions_by_user.values())


# Description: A second consumer group replays everything; all are duplicates.
def test_replay_from_the_start_changes_nothing(settings):
    producer.run(settings, users=3, events=6, duplicate=False, poison=False)
    first = consumer.run(settings, max_messages=6, idle_timeout=30)
    assert first[consumer.PROCESSED] == 6

    # A new group ID starts from the first message again, like a reprocessing job would
    replay = Settings(**{**settings.__dict__, "group_id": settings.group_id + "-replay"})
    second = consumer.run(replay, max_messages=6, idle_timeout=30)
    assert second == {consumer.PROCESSED: 0, consumer.DUPLICATE: 6, consumer.DLQ: 0}
