# Kafka event pipeline package: an idempotent producer (producer.py), an at-least-once
# consumer (consumer.py), an idempotency store in SQLite (store.py) and a dead-letter
# queue (DLQ): consumer.py sends bad messages there, and compose.yaml creates the topic.
# Event format and validation in events.py, settings in config.py.
