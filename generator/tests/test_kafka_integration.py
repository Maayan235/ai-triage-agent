"""End-to-end test against the real Kafka from deploy/docker-compose.yml.

Skipped unless RUN_KAFKA_TESTS=1, so plain `pytest` works without Docker:
    RUN_KAFKA_TESTS=1 .venv/bin/python -m pytest -m integration
"""

import json
import os
import random
import time
import uuid

import pytest

from eventgen.producer import DeliveryStats, kafka_config_from_env, send_batch, topic_from_env
from eventgen.scenarios import run_all_ending_at

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("RUN_KAFKA_TESTS") != "1",
                       reason="set RUN_KAFKA_TESTS=1 with the compose stack running"),
]


def test_events_round_trip_through_kafka():
    from confluent_kafka import Consumer, Producer

    from datetime import datetime, timezone
    seed = random.randrange(2**62)  # fresh seed -> event_ids nobody has sent before
    batch = run_all_ending_at(seed, datetime.now(timezone.utc))
    expected = {str(le.event.event_id): le for le in batch}

    producer, stats = Producer(kafka_config_from_env()), DeliveryStats()
    send_batch(producer, topic_from_env(), batch, stats)
    assert producer.flush(30) == 0
    assert stats.delivered == len(batch) and stats.failed == 0

    consumer = Consumer({
        "bootstrap.servers": kafka_config_from_env()["bootstrap.servers"],
        "group.id": f"eventgen-test-{uuid.uuid4()}",  # new group -> reads from the start
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([topic_from_env()])
    seen: dict[str, tuple[bytes, int]] = {}
    deadline = time.monotonic() + 60
    try:
        while len(seen) < len(expected) and time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            event = json.loads(msg.value())
            if event["event_id"] in expected:
                seen[event["event_id"]] = (msg.key(), msg.partition())
                assert dict(msg.headers())["schema_version"] == b"1"
                assert "expected_severity" not in event
    finally:
        consumer.close()

    assert set(seen) == set(expected), f"only {len(seen)}/{len(expected)} came back"
    for event_id, (key, partition) in seen.items():
        assert key == expected[event_id].event.user.encode()
    # Same key -> same partition: each user's events all landed on one partition.
    partitions_per_user: dict[bytes, set[int]] = {}
    for key, partition in seen.values():
        partitions_per_user.setdefault(key, set()).add(partition)
    assert all(len(p) == 1 for p in partitions_per_user.values())
