# Shortcuts for the lab. Run `make help` to list them.
BROKERS := kafka-1 kafka-2 kafka-3
KAFKA_BIN := /opt/kafka/bin
BOOTSTRAP := kafka-1:29092
PYTHON ?= python3.13
VENV := .venv
PY := $(VENV)/bin/python

.PHONY: help venv up topics ui down clean status consumer-lag consumer-members stop-broker start-broker lint test test-unit test-int produce consume

help: ## List the targets
	@grep -E '^[a-z_-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-16s %s\n", $$1, $$2}'

venv: ## Create .venv and install the dependencies
	$(PYTHON) -m venv $(VENV)
	$(PY) -m pip install --quiet --upgrade pip
	$(PY) -m pip install --quiet -r requirements-dev.txt

up: ## Start the 3 brokers and wait until they're healthy
	docker compose up -d --wait $(BROKERS)

topics: ## Create the topics (safe to run again)
	docker compose run --rm kafka-init

ui: ## Start Kafka UI on http://localhost:8080
	docker compose --profile ui up -d kafka-ui

down: ## Stop everything, keep the data
	docker compose --profile ui --profile init down

clean: ## Stop everything and delete the data and the local database
	docker compose --profile ui --profile init down -v
	rm -f processed_events.db processed_events.db-*

status: ## Show partitions, leaders and in-sync replicas
	docker compose exec kafka-1 $(KAFKA_BIN)/kafka-topics.sh --bootstrap-server $(BOOTSTRAP) --describe
	docker compose exec kafka-1 $(KAFKA_BIN)/kafka-metadata-quorum.sh --bootstrap-server $(BOOTSTRAP) describe --status

consumer-lag: ## Show the consumer group's offsets and lag
	@docker compose exec kafka-1 $(KAFKA_BIN)/kafka-consumer-groups.sh --bootstrap-server $(BOOTSTRAP) --describe --group order-processors

consumer-members: ## Show every consumer in the group, including idle ones
	@docker compose exec kafka-1 $(KAFKA_BIN)/kafka-consumer-groups.sh --bootstrap-server $(BOOTSTRAP) --describe --group order-processors --members

stop-broker: ## Stop one broker: make stop-broker N=3
	docker compose stop kafka-$(N)

start-broker: ## Start a stopped broker again: make start-broker N=3
	docker compose start kafka-$(N)

produce: ## Send the sample events (valid, duplicate, malformed)
	$(PY) -m pipeline.producer

consume: ## Run one consumer (Ctrl+C to stop)
	$(PY) -m pipeline.consumer

lint: ## ruff lint and format check
	$(PY) -m ruff check .
	$(PY) -m ruff format --check .

test-unit: ## Unit tests (no Kafka needed)
	$(PY) -m pytest -m "not integration"

test-int: ## Integration tests against the running cluster
	$(PY) -m pytest -m integration

test: test-unit test-int ## All tests
