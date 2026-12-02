"""Tests for sending to Kafka, using a fake producer (no Kafka needed)."""

import json
import random
from datetime import datetime, timezone

import pytest

from eventgen.__main__ import main, round_seeds
from eventgen.labels import GroundTruthLabel
from eventgen.producer import DeliveryStats, send_batch, to_message
from eventgen.scenarios import run_all, run_all_ending_at

START = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
LABEL_ONLY_FIELDS = set(GroundTruthLabel.model_fields) - {"event_id"}


class FakeProducer:
    """Records produce() calls. Like the real one, it reports delivery only
    inside poll()/flush(), not inside produce()."""

    def __init__(self, fail_every: int = 0, buffer_errors: int = 0, interrupt_on_call: int = 0):
        self.messages: list[dict] = []
        self._pending = []
        self.fail_every = fail_every          # fail every Nth message (0 = never)
        self.buffer_errors = buffer_errors    # raise BufferError this many times first
        self.interrupt_on_call = interrupt_on_call  # simulate Ctrl-C on the Nth produce()
        self.flushed = False
        self._calls = 0

    def produce(self, topic, *, key, value, headers, on_delivery):
        self._calls += 1
        if self.interrupt_on_call and self._calls == self.interrupt_on_call:
            raise KeyboardInterrupt
        if self.buffer_errors:
            self.buffer_errors -= 1
            raise BufferError("queue full")
        self.messages.append(dict(topic=topic, key=key, value=value, headers=headers))
        failed = self.fail_every and len(self.messages) % self.fail_every == 0
        self._pending.append((on_delivery, "simulated failure" if failed else None))

    def poll(self, timeout):
        for callback, err in self._pending:
            callback(err, None)
        n, self._pending = len(self._pending), []
        return n

    def flush(self, timeout):
        self.flushed = True
        self.poll(0)
        return 0


def run_kafka_cli(tmp_path, *extra, producer=None, monkeypatch=None):
    producer = producer or FakeProducer()
    labels = tmp_path / "labels.jsonl"
    code = main(["--sink", "kafka", "--labels-out", str(labels), *extra],
                producer_factory=lambda config: producer)
    events = [json.loads(m["value"]) for m in producer.messages]
    label_lines = [json.loads(line) for line in labels.read_text().splitlines()]
    return code, producer, events, label_lines


# --- One message ------------------------------------------------------------------
def test_message_key_is_user_and_value_is_the_event_json():
    le = run_all(random.Random(1), START)[0]
    key, value, headers = to_message(le)
    assert key == le.event.user.encode()
    assert value == le.event.model_dump_json().encode()
    assert headers == [("schema_version", b"1")]
    assert not LABEL_ONLY_FIELDS & set(json.loads(value))


def test_default_bootstrap_is_ipv4_and_env_overrides_it(monkeypatch):
    from eventgen.producer import kafka_config_from_env
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    assert kafka_config_from_env()["bootstrap.servers"] == "127.0.0.1:9092"
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    assert kafka_config_from_env()["bootstrap.servers"] == "kafka:19092"


# --- One batch ----------------------------------------------------------------------
def test_batch_is_sent_in_timestamp_order_with_labels_written_alongside(tmp_path):
    batch = run_all(random.Random(1), START)
    producer, stats = FakeProducer(), DeliveryStats()
    with (tmp_path / "labels.jsonl").open("w") as f:
        assert send_batch(producer, "raw-events", batch, stats, f) == len(batch)
    events = [json.loads(m["value"]) for m in producer.messages]
    labels = [json.loads(line) for line in (tmp_path / "labels.jsonl").read_text().splitlines()]

    assert [e["timestamp"] for e in events] == sorted(e["timestamp"] for e in events)
    assert [e["event_id"] for e in events] == [lab["event_id"] for lab in labels]
    assert all(m["topic"] == "raw-events" for m in producer.messages)
    assert stats.delivered == len(batch) and stats.failed == 0


def test_full_local_queue_is_retried_not_lost():
    batch = run_all(random.Random(1), START)
    producer, stats = FakeProducer(buffer_errors=3), DeliveryStats()
    send_batch(producer, "raw-events", batch, stats)
    assert len(producer.messages) == len(batch)


# --- Timestamps end at "now" -----------------------------------------------------------
@pytest.mark.parametrize("seed", range(10))
def test_run_all_ending_at_puts_last_event_exactly_at_end(seed):
    events = run_all_ending_at(seed, START)
    assert max(le.event.timestamp for le in events) == START
    # Same event_ids as a normal run with the same seed: they don't depend on time.
    assert ([le.event.event_id for le in events]
            == [le.event.event_id for le in run_all(random.Random(seed), START)])


def test_kafka_mode_never_sends_future_timestamps(tmp_path):
    before = datetime.now(timezone.utc)
    _, _, events, _ = run_kafka_cli(tmp_path, "--seed", "42")
    after = datetime.now(timezone.utc)
    newest = max(datetime.fromisoformat(e["timestamp"]) for e in events)
    assert before.replace(microsecond=0) <= newest <= after


# --- CLI in kafka mode ------------------------------------------------------------------
def events_in_seed(seed: int) -> int:
    return len(run_all(random.Random(seed), START))


def test_kafka_mode_sends_events_and_writes_labels_to_file_only(tmp_path, capsys):
    n = events_in_seed(42)
    code, producer, events, labels = run_kafka_cli(tmp_path, "--seed", "42")
    assert code == 0 and producer.flushed
    assert len(events) == len(labels) == n
    assert {e["event_id"] for e in events} == {lab["event_id"] for lab in labels}
    assert all(not LABEL_ONLY_FIELDS & set(e) for e in events)
    assert f"delivered={n} failed=0" in capsys.readouterr().err


def test_round_one_has_the_same_event_ids_as_stdout_mode(tmp_path, capsys):
    _, _, events, _ = run_kafka_cli(tmp_path, "--seed", "42")
    capsys.readouterr()
    main(["--seed", "42", "--start", "2026-12-01T09:00:00Z"])
    stdout_ids = [json.loads(line)["event_id"]
                  for line in capsys.readouterr().out.split("=== Labels")[0].splitlines()
                  if line.startswith("{")]
    assert {e["event_id"] for e in events} == set(stdout_ids)


def test_several_rounds_are_reproducible_and_have_distinct_ids(tmp_path, monkeypatch):
    monkeypatch.setattr("eventgen.__main__.time.sleep", lambda s: None)  # don't actually wait
    _, _, run1, _ = run_kafka_cli(tmp_path, "--seed", "7", "--rounds", "3")
    _, _, run2, _ = run_kafka_cli(tmp_path, "--seed", "7", "--rounds", "3")
    ids1 = [e["event_id"] for e in run1]
    assert len(ids1) == len(set(ids1))                  # rounds don't repeat IDs
    assert ids1 == [e["event_id"] for e in run2]        # same seed -> same IDs


def test_delivery_failures_give_exit_code_1(tmp_path, capsys):
    code, *_ = run_kafka_cli(tmp_path, "--seed", "42", producer=FakeProducer(fail_every=10))
    assert code == 1
    err = capsys.readouterr().err
    assert f"failed={events_in_seed(42) // 10}" in err and "simulated failure" in err


def test_ctrl_c_flushes_and_keeps_labels_of_finished_rounds(tmp_path, monkeypatch):
    monkeypatch.setattr("eventgen.__main__.time.sleep", lambda s: None)
    first_round = events_in_seed(42)
    producer = FakeProducer(interrupt_on_call=first_round + 5)  # Ctrl-C during round 2
    code, producer, events, labels = run_kafka_cli(
        tmp_path, "--seed", "42", "--rounds", "0", producer=producer)
    assert code == 0 and producer.flushed
    assert len(events) == first_round + 4
    assert len(labels) >= first_round  # round 1 complete; round 2 partially written


def test_round_seeds_start_with_the_given_seed():
    seeds = round_seeds(42)
    assert [next(seeds) for _ in range(3)][0] == 42


@pytest.mark.parametrize("argv", [
    ["--rounds", "2"],                                   # rounds need kafka mode
    ["--sink", "kafka", "--rounds", "2", "--start", "2026-12-01T09:00:00Z"],
    ["--sink", "kafka", "--rounds", "-1"],
])
def test_invalid_option_combinations_are_rejected(argv):
    with pytest.raises(SystemExit):
        main(argv, producer_factory=lambda c: FakeProducer())
