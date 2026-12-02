# generator

Python service that produces synthetic security events: normal activity, attacks, and
benign lookalikes. Each event comes with a ground-truth label, kept in a separate record.
See [`docs/event-schema.md`](../docs/event-schema.md) for the schema and scenarios.

For now it only prints to the screen. Publishing to Kafka (`raw-events`) comes next.

## Setup (once)

Requires Python 3.12 (MacPorts: `sudo port install python312`).

```bash
cd generator
/opt/local/bin/python3.12 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
```

- `requirements.txt`: runtime dependencies, all pinned, including indirect ones
- `requirements-dev.txt`: the above plus pytest

## Run

```bash
.venv/bin/python -m eventgen                                     # random seed, start = now
.venv/bin/python -m eventgen --seed 42                           # reproducible
.venv/bin/python -m eventgen --seed 42 --start 2026-12-01T09:00:00Z   # byte-for-byte identical
```

It runs every scenario once and prints two sections: **Events** (what the agent sees) and
**Labels** (ground truth, never sent to the agent). The seed and start time go to stderr.

### About seeds

- **No `--seed`** → a random seed is picked and printed to stderr (`seed=833294196 ...`),
  so any run can be reproduced.
- **Same seed → same `event_id`s**, even with a different `--start`. That's handy for
  testing **dedupe in the Go ingest service**: send the same seed twice and every event
  should be stored once.
- The flip side: in normal runs, **don't reuse a seed**, or the ingest service will
  drop the new events as duplicates.

## Test

```bash
.venv/bin/python -m pytest          # ~850 tests, about 2 seconds
```

Tests cover the schema, every scenario (across 25 seeds), and the CLI.

## Layout

```
eventgen/
├── schema.py        # Event model: what the agent sees
├── labels.py        # GroundTruthLabel model: the answer key
├── threat_intel.py  # IP ranges, known-bad IPs, corporate VPN IPs, country coordinates
├── scenarios.py     # one function per scenario + the SCENARIOS registry
└── __main__.py      # CLI: python -m eventgen
tests/
```
