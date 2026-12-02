"""Send labeled events to Kafka.

Events go to the Kafka topic. Labels NEVER do: they go to a local file
for evals, so nothing downstream (ingest, agent) can see the answers.
"""

import os
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol, TextIO

from .scenarios import LabeledEvent

SCHEMA_VERSION = b"1"
DELIVERY_TIMEOUT_MS = 30_000  # give up on a message after 30s (librdkafka default: 5 min)


def kafka_config_from_env() -> dict[str, Any]:
    return {
        # 127.0.0.1, not "localhost": see the note in deploy/docker-compose.yml (IPv6 ::1).
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        "client.id": "eventgen",
        "acks": "all",                 # wait until Kafka has really stored the message
        "enable.idempotence": True,    # retries never create duplicates or reorder
        "linger.ms": 5,                # batch messages for up to 5 ms
        "message.timeout.ms": DELIVERY_TIMEOUT_MS,
    }


def topic_from_env() -> str:
    return os.environ.get("KAFKA_TOPIC", "raw-events")


class ProducerLike(Protocol):
    """The three methods we use from confluent_kafka.Producer.
    Tests pass a fake that has the same methods."""

    def produce(self, topic: str, *, key: bytes, value: bytes,
                headers: list[tuple[str, bytes]], on_delivery: Callable[..., None]) -> None: ...

    def poll(self, timeout: float) -> int: ...

    def flush(self, timeout: float) -> int: ...


@dataclass
class DeliveryStats:
    delivered: int = 0
    failed: int = 0
    errors: list[str] = field(default_factory=list)

    def on_delivery(self, err: Any, msg: Any) -> None:
        # Called by the producer (inside poll/flush) once per message.
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1
            if len(self.errors) < 5:  # keep a few examples, not thousands
                self.errors.append(str(err))


def to_message(le: LabeledEvent) -> tuple[bytes, bytes, list[tuple[str, bytes]]]:
    """Key = user (keeps each user's events in order on one partition),
    value = the event JSON, exactly as printed by the CLI. No label fields."""
    event = le.event
    return (event.user.encode(), event.model_dump_json().encode(),
            [("schema_version", SCHEMA_VERSION)])


def send_batch(producer: ProducerLike, topic: str, batch: list[LabeledEvent],
               stats: DeliveryStats, labels_file: TextIO | None = None) -> int:
    """Queue one batch for sending, in timestamp order. Returns how many were queued.
    Sending is asynchronous: call producer.flush() to wait for delivery."""
    ordered = sorted(batch, key=lambda le: le.event.timestamp)
    for le in ordered:
        key, value, headers = to_message(le)
        while True:
            try:
                producer.produce(topic, key=key, value=value, headers=headers,
                                 on_delivery=stats.on_delivery)
                break
            except BufferError:
                # Local send queue is full: let it drain a bit, then retry.
                producer.poll(0.5)
        producer.poll(0)  # run any pending delivery callbacks
        if labels_file is not None:
            labels_file.write(le.label.model_dump_json() + "\n")
    if labels_file is not None:
        labels_file.flush()  # so labels survive a Ctrl-C
    return len(ordered)
