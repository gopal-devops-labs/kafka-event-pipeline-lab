# Synopsis: At-least-once consumer: manual commits, an idempotency store and a DLQ.
#           Run: make consume   (run several copies to share the partitions;
#           --crash-after N for the crash demo). Stops cleanly on Ctrl+C or SIGTERM.

import argparse
import logging
import os
import signal
import sys
import time

from confluent_kafka import Consumer, KafkaError, Message, Producer

from pipeline.config import Settings
from pipeline.events import InvalidEventError, parse_event
from pipeline.store import IdempotencyStore

log = logging.getLogger("consumer")

PROCESSED, DUPLICATE, DLQ = "processed", "duplicate", "dlq"


# Description: Create a consumer with manual commits and cooperative-sticky rebalancing.
def build_consumer(settings: Settings) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": settings.group_id,
            "auto.offset.reset": "earliest",  # a new group starts from the oldest message
            "enable.auto.commit": False,  # commit only after the message is handled
            "partition.assignment.strategy": "cooperative-sticky",  # rebalances don't stop everyone
            # A crashed consumer loses its partitions after 10 s without heartbeats (default 45 s).
            "session.timeout.ms": 10000,
        }
    )


# Description: Create the producer that writes failed messages to the dead-letter topic.
def build_dlq_producer(settings: Settings) -> Producer:
    return Producer(
        {"bootstrap.servers": settings.bootstrap_servers, "acks": "all", "enable.idempotence": True}
    )


# Description: Headers saying where a failed message came from and why it failed.
def dlq_headers(msg: Message, reason: str) -> list[tuple[str, bytes]]:
    return [
        ("original_topic", msg.topic().encode()),
        ("original_partition", str(msg.partition()).encode()),
        ("original_offset", str(msg.offset()).encode()),
        ("error_reason", reason.encode()),
    ]


# Description: Copy a message to the DLQ and wait until the write is confirmed.
def send_to_dlq(dlq: Producer, dlq_topic: str, msg: Message, reason: str) -> None:
    dlq.produce(dlq_topic, key=msg.key(), value=msg.value(), headers=dlq_headers(msg, reason))
    # Wait until the DLQ write is confirmed: the offset is committed next, so the original is gone.
    if dlq.flush(30) != 0:
        raise RuntimeError("DLQ write not confirmed; not committing the offset")


# Description: Process one message: save it, skip it as a duplicate, or send it to the DLQ.
def handle(msg: Message, store: IdempotencyStore, dlq: Producer, dlq_topic: str) -> str:
    # Bad data will never succeed, so don't retry it: park it in the DLQ and move on
    try:
        event = parse_event(msg.value())
    except InvalidEventError as err:
        send_to_dlq(dlq, dlq_topic, msg, str(err))
        log.warning("dlq partition=%s offset=%s reason=%s", msg.partition(), msg.offset(), err)
        return DLQ

    # Valid event: record() saves it only if this event_id hasn't been seen before
    if store.record(event):
        log.info(
            "processed user=%s event=%s partition=%s offset=%s amount=%.2f",
            event["user_id"],
            event["event_id"][:8],
            msg.partition(),
            msg.offset(),
            event["amount"],
        )
        return PROCESSED

    # Same event_id already saved (a redelivery or an upstream resend): no second effect
    log.info(
        "duplicate skipped event=%s partition=%s offset=%s",
        event["event_id"][:8],
        msg.partition(),
        msg.offset(),
    )
    return DUPLICATE


# Description: Set by Ctrl+C or SIGTERM; the loop finishes the current message, then stops.
class StopFlag:
    # Description: Install the SIGINT and SIGTERM handlers.
    def __init__(self) -> None:
        self.stop = False
        signal.signal(signal.SIGINT, self._set)
        signal.signal(signal.SIGTERM, self._set)

    # Description: Signal handler: ask the consume loop to stop.
    def _set(self, *_: object) -> None:
        self.stop = True


# Description: Consume until stopped, committing each offset only after the message is handled.
def run(
    settings: Settings,
    max_messages: int | None = None,
    idle_timeout: float | None = None,
    crash_after: int | None = None,
    stop: StopFlag | None = None,
) -> dict[str, int]:
    counts = {PROCESSED: 0, DUPLICATE: 0, DLQ: 0}
    store = IdempotencyStore(settings.db_path)
    consumer = build_consumer(settings)
    dlq = build_dlq_producer(settings)

    # Join the consumer group; Kafka assigns this process some of the topic's partitions
    consumer.subscribe([settings.topic])
    log.info("listening on %s as group %s", settings.topic, settings.group_id)
    handled = 0
    last_message = time.monotonic()
    try:
        while not (stop and stop.stop):  # checked between messages, never in the middle of one
            # poll() also sends heartbeats; a consumer that stops polling is removed from the group
            msg = consumer.poll(1.0)
            if msg is None:  # nothing arrived within 1 s
                if idle_timeout is not None and time.monotonic() - last_message > idle_timeout:
                    break
                continue
            if msg.error():  # end-of-partition notices are normal; log anything else
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("kafka error: %s", msg.error())
                continue
            last_message = time.monotonic()

            # Process first ...
            counts[handle(msg, store, dlq, settings.dlq_topic)] += 1
            handled += 1
            if crash_after is not None and handled >= crash_after:
                log.error("demo: crashing before the commit (message handled, offset not saved)")
                os._exit(1)  # no cleanup at all, like a killed process

            # ... then commit. A crash between the two means redelivery (at-least-once),
            # and the idempotency store turns that redelivery into a "duplicate".
            consumer.commit(message=msg, asynchronous=False)
            if max_messages is not None and handled >= max_messages:
                break
    finally:
        consumer.close()  # leaves the group cleanly, so its partitions move at once
        store.close()
    log.info("stopped: %s", counts)
    return counts


# Description: Command-line entry point: parse options and consume until Ctrl+C or SIGTERM.
def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(
        description="Consume order events: at-least-once, idempotency store, DLQ."
    )
    parser.add_argument(
        "--crash-after",
        type=int,
        metavar="N",
        help="demo: exit hard after handling N messages, before committing the Nth offset",
    )
    args = parser.parse_args()
    # No message limit or idle timeout here: run until Ctrl+C or SIGTERM sets the stop flag
    run(Settings.from_env(), crash_after=args.crash_after, stop=StopFlag())
    return 0


if __name__ == "__main__":
    sys.exit(main())
