# Synopsis: Sends order events keyed by user (acks=all, idempotent producer), plus a duplicate
#           and a malformed message for the demos.
#           Run: make produce   (options: --users N --events N --no-duplicate --no-poison)
#           Exit code: 0 if every message was delivered, 1 if any failed.

import argparse
import logging
import sys

from confluent_kafka import KafkaError, Message, Producer

from pipeline.config import Settings
from pipeline.events import encode, make_event

log = logging.getLogger("producer")


# Description: Create a producer for durable, duplicate-free writes (acks=all, idempotence).
def build_producer(settings: Settings) -> Producer:
    return Producer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "acks": "all",  # wait for every in-sync replica (at least min.insync.replicas)
            "enable.idempotence": True,  # retries can't create duplicates or reorder a partition
            "delivery.timeout.ms": 30000,  # give up on a message after 30 s, then report the error
            # Same key-to-partition mapping as the Java client, so mixed-language producers agree.
            "partitioner": "murmur2_random",
        }
    )


# Description: Delivery callback that counts delivered messages and collects failures.
class DeliveryTracker:
    # Description: Start with zero delivered and no failures.
    def __init__(self) -> None:
        self.delivered = 0
        self.failed: list[KafkaError] = []

    # Description: Record one message's result; called by the Kafka client.
    def __call__(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self.failed.append(err)
            log.error("delivery failed: %s", err)
        else:
            self.delivered += 1
            log.info(
                "produced key=%s partition=%s offset=%s",
                msg.key().decode(),
                msg.partition(),
                msg.offset(),
            )


# Description: Queue one message (asynchronous) and serve callbacks for earlier ones.
def send(producer: Producer, topic: str, key: str, value: bytes, tracker: DeliveryTracker) -> None:
    # produce() only adds the message to a local buffer; the result comes later via the tracker
    producer.produce(topic=topic, key=key.encode("utf-8"), value=value, on_delivery=tracker)
    producer.poll(0)  # serve delivery callbacks for earlier messages


# Description: Send the demo events and wait for every delivery result.
def run(
    settings: Settings, users: int = 3, events: int = 6, duplicate: bool = True, poison: bool = True
) -> DeliveryTracker:
    producer = build_producer(settings)
    tracker = DeliveryTracker()
    sent = []

    # 1. Normal events, spread over the users (user-0, user-1, ...). The user ID is the key,
    #    so all events of one user go to the same partition and stay in order.
    for i in range(events):
        event = make_event(user_id=f"user-{i % users}", action="order_placed", amount=19.99 + i * 5)
        send(producer, settings.topic, event["user_id"], encode(event), tracker)
        sent.append(event)

    # 2. Demo: resend one earlier event with the same event_id; the consumer must skip it.
    if duplicate and sent:
        log.info("demo: sending the same event_id again, as a producer retry from upstream would")
        repeat = sent[min(2, len(sent) - 1)]
        send(producer, settings.topic, repeat["user_id"], encode(repeat), tracker)

    # 3. Demo: a message that isn't valid JSON; the consumer must send it to the DLQ.
    if poison:
        log.info("demo: sending a malformed message (a 'poison pill')")
        send(producer, settings.topic, "user-1", b"{corrupted_json: missing_quotes", tracker)

    # 4. Wait until every message is confirmed or has failed (35 s > delivery.timeout.ms).
    remaining = producer.flush(35)
    if remaining:
        log.error("%d messages still undelivered after flush", remaining)
    log.info("delivered=%d failed=%d", tracker.delivered, len(tracker.failed))
    return tracker


# Description: Command-line entry point: parse options and run the producer.
def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(
        description="Send demo order events to Kafka (acks=all, idempotent)."
    )
    parser.add_argument("--users", type=int, default=3)
    parser.add_argument("--events", type=int, default=6)
    parser.add_argument("--no-duplicate", action="store_true", help="skip the duplicate event")
    parser.add_argument("--no-poison", action="store_true", help="skip the malformed message")
    args = parser.parse_args()
    tracker = run(
        Settings.from_env(),  # broker list and topic from environment variables
        users=args.users,
        events=args.events,
        duplicate=not args.no_duplicate,
        poison=not args.no_poison,
    )
    return 1 if tracker.failed else 0  # non-zero exit code so a script or CI step can react


if __name__ == "__main__":
    sys.exit(main())
