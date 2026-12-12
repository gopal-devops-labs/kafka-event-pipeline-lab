# kafka-event-pipeline-lab

A Kafka event pipeline in Python, built and tested the way a platform team
would run one:

- **Three-node Kafka cluster in KRaft mode** (no ZooKeeper): every partition
  has 3 replicas, and a write needs 2 in-sync copies, so the cluster survives
  one broker failure without losing data
- **Idempotent producer:** `acks=all`, idempotence on, events keyed by user so
  each user's events stay in order on one partition
- **At-least-once consumer:** offsets committed only after an event is
  handled; a SQLite idempotency store turns repeated deliveries into no-ops
- **Dead-letter queue:** malformed messages go to their own topic with
  headers saying where they came from and why they failed, so one bad message
  never blocks the rest
- **CI that breaks things on purpose:** every pull request runs lint, unit
  tests and a dependency audit, then starts the 3-broker cluster in GitHub
  Actions, runs the pipeline end to end, stops one broker and runs it again,
  then stops a second broker and checks that writes are refused

Everything runs locally in Docker and in GitHub Actions: no cloud account and
no cost.

## About this project

A hands-on portfolio lab. I designed the solution following enterprise
practices, reviewed the code, and tested every failure scenario below end to
end. The development was done with Claude Code as a pair programmer: the
Python producer and consumer, the Kafka cluster setup, the tests and the CI
pipeline.

Shared as is under the [MIT license](LICENSE): fork it and use it freely. It
isn't maintained for outside contributions, so issues and pull requests are
turned off.

## What it builds

```mermaid
---
config:
  flowchart:
    wrappingWidth: 640
---
flowchart TB
  prod["<b>Producer</b><br/>key = user_id, acks=all, idempotent"]

  subgraph cluster[" "]
    topic["<b>Kafka cluster, KRaft mode</b>: 3 nodes, each a broker + a controller<br/>topic <b>user-events</b>: 3 partitions (P0, P1, P2) × 3 replicas, min.insync.replicas=2"]:::title
    subgraph n1["kafka-1 (127.0.0.1:9092)"]
      k1c(["Controller<br/>Raft voter, active"]):::ctlActive
      subgraph k1b["Broker"]
        k1p0["P0 follower"]:::follower
        k1p1["P1 leader"]:::leader
        k1p2["P2 follower"]:::follower
      end
    end
    subgraph n2["kafka-2 (127.0.0.1:9093)"]
      k2c(["Controller<br/>Raft voter, standby"]):::ctl
      subgraph k2b["Broker"]
        k2p0["P0 follower"]:::follower
        k2p1["P1 follower"]:::follower
        k2p2["P2 leader"]:::leader
      end
    end
    subgraph n3["kafka-3 (127.0.0.1:9094)"]
      k3c(["Controller<br/>Raft voter, standby"]):::ctl
      subgraph k3b["Broker"]
        k3p0["P0 leader"]:::leader
        k3p1["P1 follower"]:::follower
        k3p2["P2 follower"]:::follower
      end
    end
    key["green = partition leader (all reads and writes) · grey = follower (a copy, takes over if the leader fails)"]:::title
    topic ~~~ k1c & k2c & k3c
    k1c ~~~ k1p0 ~~~ k1p1 ~~~ k1p2
    k2c ~~~ k2p0 ~~~ k2p1 ~~~ k2p2
    k3c ~~~ k3p0 ~~~ k3p1 ~~~ k3p2
    k1p2 & k2p2 & k3p2 ~~~ key
  end

  subgraph group["Consumer group: order-processors"]
    c1["consumer 1<br/>reads P0"]
    c2["consumer 2<br/>reads P1"]
    c3["consumer 3<br/>reads P2"]
  end

  dlqt["<b>user-events-dlq</b><br/>1 partition × 3 replicas<br/>failed messages + origin headers"]
  db[("<b>SQLite</b><br/>order + event_id<br/>in one transaction")]

  prod -- "each message goes to its partition's leader;<br/>followers copy it" --> topic
  key --> c1
  key -- "each consumer reads one<br/>partition, from its leader" --> c2
  key --> c3
  c2 -- "valid event: saved once,<br/>then offset committed" --> db
  c2 -- "malformed<br/>message" --> dlqt
  ui["Kafka UI (optional)<br/>localhost:8080"] -. "browse topics,<br/>messages, lag" .-> topic

  classDef title fill:none,stroke:none
  classDef leader fill:#2ea043,stroke:#1a7f37,color:#ffffff
  classDef follower fill:#d0d7de,stroke:#8c959f,color:#24292f
  classDef ctl fill:#ddf4ff,stroke:#54aeff,color:#0a3069
  classDef ctlActive fill:#0969da,stroke:#0550ae,color:#ffffff
  linkStyle 15 stroke:#2f81f7,stroke-width:3px
  linkStyle 16,17,18 stroke:#a371f7,stroke-width:3px
  linkStyle 20 stroke:#f0883e,stroke-width:3px
  style cluster stroke:#3fb950,stroke-width:3px
  style group stroke:#a371f7,stroke-width:3px
```

Leader placement is a snapshot of `make status`; Kafka moves leaders when a broker fails and moves them back later.

| Part | What it does |
|---|---|
| `compose.yaml` | Three Kafka 4.4 nodes (each a broker and a controller), a one-shot job that creates the topics, and Kafka UI (optional). Images pinned to versions. |
| `pipeline/producer.py` | Sends order events keyed by `user_id`, then (for the demos) one repeated event and one malformed message. Reports every delivery and exits non-zero if any failed. |
| `pipeline/consumer.py` | Joins the consumer group, validates each event, saves it once, sends bad messages to the DLQ, then commits the offset. Stops cleanly on Ctrl+C or SIGTERM. |
| `pipeline/store.py` | Saves the order and its `event_id` in one SQLite transaction, so a repeated event has no second effect. |
| `pipeline/events.py` | The event format and its validation, with a short reason for every rejection. |
| `tests/` | Unit tests (no Kafka needed) and integration tests against the real cluster. |
| `Makefile` | Shortcuts: `make help` lists them. |

## Repository layout

```
.
├── .github/
│   ├── workflows/ci.yml       # every PR: checks job, then the cluster and failure scenarios
│   └── CODEOWNERS
├── pipeline/
│   ├── config.py              # settings from environment variables
│   ├── events.py              # event format and validation
│   ├── store.py               # idempotency store (SQLite)
│   ├── producer.py            # python -m pipeline.producer
│   └── consumer.py            # python -m pipeline.consumer
├── tests/
│   ├── unit/                  # validation, store, consumer decisions with fake Kafka objects
│   └── integration/           # end to end against the cluster
├── compose.yaml               # 3 Kafka nodes (KRaft), topic setup job, Kafka UI
├── Makefile                   # make up | topics | produce | consume | status | consumer-lag | consumer-members | test ...
├── pyproject.toml             # ruff (including security rules) and pytest settings
├── requirements.txt           # confluent-kafka, pinned
├── requirements-dev.txt       # pytest, ruff, pip-audit, pinned
├── .pre-commit-config.yaml    # ruff and gitleaks on every commit
└── LICENSE                    # MIT
```

## Design choices

### Features

**Durability**
- **Replication factor 3, `min.insync.replicas=2`, producer `acks=all`:** a
  write is confirmed only when 2 brokers have it. One broker can fail with no
  data loss and no downtime; with two down, writes are refused rather than
  accepted with a single copy.
- **Each node is both broker and controller:** 3 controllers form a quorum that
  survives one failure. Production clusters usually run dedicated controllers.
- **Topics created on purpose:** auto-creation is off, so a typo in a client
  can't create a topic with the wrong settings.

**Delivery**
- **Idempotent producer:** broker-side sequence numbers stop retries from
  writing duplicates or reordering a partition.
- **Key = `user_id`, murmur2 partitioner:** the same mapping as the Java
  client, so producers in different languages put a user on the same partition.
- **At-least-once, plus an idempotency store:** the consumer commits after the
  work is saved. If it crashes in between, Kafka delivers the message again,
  and the store recognizes its `event_id`. The order and the `event_id` are
  saved in one transaction, so there is never an order without its ID.
- **DLQ before commit:** a bad message's offset is committed only after the
  DLQ write is confirmed, so it can't be lost in between.

**Consumer group**
- **Cooperative-sticky assignment:** when a consumer joins or leaves, only the
  partitions that move are paused, not the whole group.
- **Session timeout 10 seconds** (default 45): a crashed consumer's partitions
  move to the others sooner. Lower means faster recovery, but more false
  alarms on a slow network.
- **Graceful shutdown:** SIGTERM (`docker stop`, Kubernetes) finishes the
  current message and leaves the group cleanly.

### Security

- **Shift-left checks:** ruff with security rules (bandit) and gitleaks on every
  commit; pip-audit for known vulnerabilities on every PR.
- **Pinned everything:** images, Python packages and GitHub Actions (by commit
  SHA); the workflow has read-only permissions.
- **Loopback only:** the broker ports and Kafka UI are published on
  `127.0.0.1`, so nothing is reachable from the network.
- **No secrets anywhere:** the lab needs no credentials, and gitleaks checks
  every commit to keep it that way.

### Testing

- **Unit tests (16):** event validation, the idempotency store and the
  consumer's decisions, with no Kafka needed.
- **Integration tests (3):** against the running 3-broker cluster, each on its
  own uniquely named topics, so runs never see each other's messages.
- **CI tests the failure modes**, not only the happy path: one broker down must
  pass; two down must refuse writes.
- **Scenarios you can run by hand:** the six [scenarios](#scenarios) below
  cover duplicates, the DLQ, rebalancing, a crash before the commit, broker
  failures and replay.

### Lab shortcuts

An enterprise setup would not allow these:

- **No encryption or authentication:** listeners are PLAINTEXT. Production uses
  TLS and SASL (SCRAM or OAuth), with ACLs per topic and consumer group.
- **All brokers on one machine:** real clusters spread brokers across
  availability zones (`broker.rack`), so a zone outage takes out one replica.
- **SQLite on the consumer's disk:** production would use a shared database,
  ideally the service's own, with the `event_id` saved in the same
  transaction as the business change (the same pattern, at scale).
- **No schema registry:** events are JSON validated in code. Production would
  use Avro, Protobuf or JSON Schema with a registry and compatibility rules.
- **Small JVM heaps** so three nodes fit on a laptop.

### Out of scope

Managed services, not used here to keep the lab free:

| | Azure | AWS |
|---|---|---|
| Managed Kafka | Event Hubs with its Kafka endpoint (no brokers to run; Kafka protocol, not Kafka itself), or Confluent Cloud on Azure | Amazon MSK (provisioned or serverless) |
| Schema registry | Event Hubs schema registry | AWS Glue Schema Registry |
| Authentication | Entra ID (OAuth) | IAM access control for MSK |

## Prerequisites

- Docker with Compose v2, with **at least 4 GB of memory** given to Docker. The
  containers use about 2 GB (3 brokers at about 0.5 GB each, Kafka UI about
  0.3 GB); the rest is for Docker's own VM. Tested with 6 GB.
  - Docker Desktop: Settings → Resources → Memory
  - colima: `colima start --cpu 4 --memory 6` (its default of 2 GB is too small)
- Python 3.13 and `make` (3.12 is allowed but not tested: `make venv PYTHON=python3.12`)
- Optional: pre-commit

## Quick start

```bash
make venv        # .venv with the pinned dependencies (Python targets also do this on first use)
make up          # 3 brokers, waits until healthy (about 30 s)
make topics      # user-events (3 partitions, 3 replicas) and user-events-dlq
make status      # leaders, replicas, in-sync replicas, controller quorum
make ui          # optional: Kafka UI on http://localhost:8080
docker compose ps   # kafka-1, kafka-2, kafka-3 "Up (healthy)"; kafka-ui "Up" if started
```

Then try the scenarios below. When you're done, follow [Cleanup](#cleanup).

## Scenarios

Each scenario lists what to run and what you should see. Use a separate
terminal for each consumer.

### 1. End to end: processed, duplicate, dead-lettered

```bash
make consume     # terminal 1
make produce     # terminal 2: 6 events, 1 repeated event, 1 malformed message
```

The consumer logs 6 `processed`, 1 `duplicate skipped` (same `event_id` as an
earlier event) and 1 `dlq`. In Kafka UI, open `user-events-dlq`: the message
has headers `original_topic`, `original_partition`, `original_offset` and
`error_reason`.

### 2. Scaling and rebalancing

A partition is read by at most one consumer in a group, so a 4th consumer on
3 partitions waits as a standby.

1. Start `make consume` in three terminals, then:

   ```bash
   make consumer-lag       # one row per partition, each with a different CONSUMER-ID
   ```

2. Start a 4th `make consume`. It joins the group but gets no partition, so
   `make consumer-lag` still shows 3 rows. To list every member, including
   the idle one:

   ```bash
   make consumer-members   # 4 members: three with #PARTITIONS 1, one with 0
   # same as:
   docker compose exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
     --bootstrap-server kafka-1:29092 --describe --group order-processors --members
   ```

3. Stop one of the first three consumers with Ctrl+C (it leaves the group
   cleanly), wait a few seconds, then:

   ```bash
   make consumer-members   # 3 members, all with #PARTITIONS 1
   make consumer-lag       # the 4th consumer's ID now owns the freed partition
   ```

**Why partition 0 may show `LOG-END-OFFSET 0`:** the partition is
`murmur2(key) % 3`. The demo's 3 keys land on P1 (`user-0`) and P2 (`user-1`,
`user-2`), so P0 stays empty and its consumer is idle. `user-8` is the first
key that maps to P0; to put messages on all 3 partitions:

```bash
.venv/bin/python -m pipeline.producer --users 9 --events 9
```

Key-based partitioning keeps each key's events in order, but it doesn't
spread data evenly when there are few keys.

### 3. Crash before the commit

```bash
make produce
.venv/bin/python -m pipeline.consumer --crash-after 3   # exits hard after the 3rd message
make consumer-lag                                       # LAG > 0: offsets not saved
make consume                                            # after ~10 s (session timeout)
```

The restarted consumer gets the 3rd message again and logs it as a
`duplicate skipped`: handled once, delivered twice, saved once. Then it
processes the rest and the lag returns to 0.

### 4. One broker down: nothing changes for the clients

```bash
make stop-broker N=3
make status              # partitions led by kafka-3 move; the in-sync replica list shrinks to 2
make produce             # still works
make test-int            # all integration tests pass
make start-broker N=3    # it catches up and rejoins the in-sync replicas
```

### 5. Two brokers down: writes are refused, not lost

```bash
make stop-broker N=2 && make stop-broker N=3
make produce             # after 30 s: delivery failed (message timed out), exit code 1
make start-broker N=2 && make start-broker N=3
```

With one node left there is neither a controller majority nor 2 in-sync
replicas, so Kafka accepts nothing. The producer reports every failed
message, so the caller can retry or alert; nothing is silently dropped.

### 6. Replay from the beginning

Stop the running consumers (Ctrl+C), then:

```bash
GROUP_ID=replay make consume
```

A new consumer group reads every message from the start. The idempotency store
reports each one as a duplicate, so the replay changes nothing.

## Quality and security checks

```bash
make lint          # ruff lint (including bandit security rules) and format check
make test-unit     # 16 unit tests, no Kafka needed
make test-int      # 3 integration tests against the running cluster
pre-commit install # once: ruff and gitleaks on every commit
```

## CI/CD

```mermaid
flowchart LR
  pr["Pull request to main"] --> checks["checks job<br/>ruff, unit tests,<br/>pip-audit"]
  checks -- pass --> it["integration job<br/>3-broker cluster in Docker"]
  it --> s1["all brokers up:<br/>tests pass"]
  s1 --> s2["1 broker stopped:<br/>tests pass"]
  s2 --> s3["2 brokers stopped:<br/>writes refused"]
```

| Workflow | Runs when | What it does |
|---|---|---|
| `ci` | Every PR to `main`, every push to `main`, or by hand | `checks` job: ruff lint and format, unit tests, pip-audit. Then the `integration` job: starts the cluster, creates the topics, runs the integration tests with 3 brokers, again with 1 stopped, then stops a second and expects writes to fail. Broker logs are printed if anything fails. |

```bash
gh workflow run ci.yml
gh run watch
```

## Cleanup

```bash
make clean       # stops the containers and deletes their data and the local database
docker volume ls | grep kafka-event || echo "no lab volumes left"   # check: nothing left
rm -rf .venv     # optional
```
