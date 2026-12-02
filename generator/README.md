# generator

Python service that produces synthetic security events: normal activity, attacks, and
benign lookalikes. Each event comes with a ground-truth label, kept in a separate record.
See [`docs/event-schema.md`](../docs/event-schema.md) for the schema and scenarios.

Events can be printed to the screen or sent to Kafka (`raw-events`).

## Setup (once)

Requires Python 3.12 (MacPorts: `sudo port install python312`).

```bash
cd generator
/opt/local/bin/python3.12 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
```

- `requirements.txt`: runtime dependencies, all pinned, including indirect ones
- `requirements-dev.txt`: the above plus pytest

## Run: print to the screen

```bash
.venv/bin/python -m eventgen                                     # random seed, last event = now
.venv/bin/python -m eventgen --seed 42                           # reproducible event_ids
.venv/bin/python -m eventgen --seed 42 --start 2026-12-01T09:00:00Z   # byte-for-byte identical
```

It runs every scenario once and prints two sections: **Events** (what the agent sees) and
**Labels** (ground truth, never sent to the agent). The seed and the first/last event times
go to stderr.

- **Without `--start`**, the batch is timed so its last event is "now" (same as Kafka mode),
  so no event is in the future. Timestamps change between runs; `event_id`s don't.
- **With `--start`**, the first event is at that time. Same seed + same `--start` gives
  byte-for-byte identical output.

## Run: send to Kafka

Start the stack first (see [`deploy/README.md`](../deploy/README.md)), then:

```bash
.venv/bin/python -m eventgen --sink kafka                                # one batch
.venv/bin/python -m eventgen --sink kafka --rounds 5 --interval 10       # 5 batches, 10s apart
.venv/bin/python -m eventgen --sink kafka --rounds 0                     # until Ctrl-C
```

- **Events** go to the topic. Message key = `user` (each user's events stay in order on one
  partition), value = the event JSON, header `schema_version: 1`.
- **Labels** never go to Kafka. They're written to `out/labels-seed<SEED>.jsonl` (gitignored),
  or to `--labels-out PATH`.
- **Timestamps end at "now"**: each batch is timed so its last event is at send time, so no
  event is in the future. Batches cover the ~1 hour before sending, so consecutive batches
  **overlap in time**: consumers must not assume events arrive in timestamp order.
- Ctrl-C stops cleanly: queued messages are flushed first.
- Exit code is `1` if any message wasn't delivered (it gives up after 30 s per message).

| Environment variable | Default |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` (not `localhost`, see the deploy README) |
| `KAFKA_TOPIC` | `raw-events` |

### About seeds

- **No `--seed`** → a random seed is picked and printed to stderr (`seed=833294196 ...`),
  so any run can be reproduced.
- **Same seed → same `event_id`s**, in both modes and even with a different `--start`.
  That's handy for testing **dedupe in the Go ingest service**: send the same seed twice and
  every event should be stored once.
- The flip side: in normal runs, **don't reuse a seed**, or the ingest service will drop the
  new events as duplicates.
- With `--rounds`, round 1 uses the seed itself and later rounds use seeds derived from it,
  so a multi-round run is reproducible too.

### Users and partitions

There are 50 fake users with ordinary names, spread over 9 home countries. The user is the
Kafka key, and librdkafka picks the partition with `crc32(key) % partitions`. The names are
**not** tuned to any partition count; the spread is whatever the hash gives. With 3 partitions
that's currently 14 / 23 / 13 users, or about 26% / 47% / 27% of events. More users would even
it out; nothing depends on it being exact.

Names like `mallory` or `eve` are avoided on purpose: an LLM might treat the name itself as a
sign of an attack.

## Test

```bash
.venv/bin/python -m pytest                                   # ~920 tests, no Kafka needed
RUN_KAFKA_TESTS=1 .venv/bin/python -m pytest -m integration  # round trip through real Kafka
```

Unit tests use a fake Kafka producer. The integration test needs the compose stack running.

## Layout

```
eventgen/
├── schema.py        # Event model: what the agent sees
├── labels.py        # GroundTruthLabel model: the answer key
├── threat_intel.py  # IP ranges, known-bad IPs, corporate VPN IPs, country coordinates
├── scenarios.py     # users, one function per scenario, the SCENARIOS registry
├── producer.py      # Kafka message format and sending
└── __main__.py      # CLI: python -m eventgen
tests/
```
