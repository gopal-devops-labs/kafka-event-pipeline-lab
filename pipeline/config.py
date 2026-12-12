# Synopsis: Settings for the producer and consumer, read from environment variables
#           (KAFKA_BOOTSTRAP_SERVERS, TOPIC, DLQ_TOPIC, GROUP_ID, DB_PATH), with defaults
#           for the local 3-broker cluster in compose.yaml.

import os
from dataclasses import dataclass


# Description: Read-only connection and naming settings shared by the producer and consumer.
@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str
    topic: str
    dlq_topic: str
    group_id: str
    db_path: str

    # Description: Build Settings from environment variables, using local defaults if not set.
    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094"
            ),
            topic=os.getenv("TOPIC", "user-events"),
            dlq_topic=os.getenv("DLQ_TOPIC", "user-events-dlq"),
            group_id=os.getenv("GROUP_ID", "order-processors"),
            db_path=os.getenv("DB_PATH", "processed_events.db"),
        )
