"""Tests for `python -m eventgen` (calls main() directly; capsys captures the output)."""

import json
from datetime import datetime, timezone

import pytest

from eventgen.__main__ import main
from eventgen.labels import GroundTruthLabel

ARGS = ["--seed", "42", "--start", "2026-12-01T09:00:00Z"]


def sections(out: str) -> tuple[list[dict], list[dict]]:
    events_part, labels_part = out.split("=== Labels")
    events = [json.loads(line) for line in events_part.splitlines() if line.startswith("{")]
    labels = [json.loads(line) for line in labels_part.splitlines() if line.startswith("{")]
    return events, labels


def test_prints_events_and_labels_in_separate_sections(capsys):
    assert main(ARGS) == 0
    events, labels = sections(capsys.readouterr().out)
    assert events and len(events) == len(labels)
    assert [e["event_id"] for e in events] == [lab["event_id"] for lab in labels]
    label_only_fields = set(GroundTruthLabel.model_fields) - {"event_id"}
    for e in events:
        assert not label_only_fields & set(e)  # no ground truth leaks into events


def test_same_seed_and_start_give_identical_output(capsys):
    main(ARGS)
    first = capsys.readouterr().out
    main(ARGS)
    assert capsys.readouterr().out == first


def test_same_seed_gives_same_event_ids_even_with_another_start(capsys):
    # Useful for testing dedupe in the ingest service: re-send a batch, same IDs.
    main(ARGS)
    ids_1 = [e["event_id"] for e in sections(capsys.readouterr().out)[0]]
    main(["--seed", "42", "--start", "2027-01-01T00:00:00Z"])
    ids_2 = [e["event_id"] for e in sections(capsys.readouterr().out)[0]]
    assert ids_1 == ids_2


FIXED_NOW = datetime(2026, 12, 2, 18, 30, 15, 123456, tzinfo=timezone.utc)


def timestamps(events: list[dict]) -> list[datetime]:
    return [datetime.fromisoformat(e["timestamp"]) for e in events]


def test_without_start_the_last_event_is_now_and_none_is_in_the_future(capsys, monkeypatch):
    monkeypatch.setattr("eventgen.__main__._now", lambda: FIXED_NOW)
    assert main(["--seed", "42"]) == 0
    events, _ = sections(capsys.readouterr().out)
    # Ends at "now" truncated to whole seconds, so never after the real now.
    assert max(timestamps(events)) == FIXED_NOW.replace(microsecond=0)


def test_without_start_event_ids_match_a_run_with_start(capsys, monkeypatch):
    monkeypatch.setattr("eventgen.__main__._now", lambda: FIXED_NOW)
    main(["--seed", "42"])
    ids_now = [e["event_id"] for e in sections(capsys.readouterr().out)[0]]
    main(ARGS)
    ids_start = [e["event_id"] for e in sections(capsys.readouterr().out)[0]]
    assert ids_now == ids_start


def test_with_start_the_first_event_is_at_start(capsys):
    main(ARGS)
    events, _ = sections(capsys.readouterr().out)
    assert min(timestamps(events)) == datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)


def test_stderr_shows_first_and_last_event_times(capsys, monkeypatch):
    monkeypatch.setattr("eventgen.__main__._now", lambda: FIXED_NOW)
    main(["--seed", "42"])
    err = capsys.readouterr().err
    assert "start=" in err and "end=2026-12-02T18:30:15+00:00" in err


def test_without_seed_a_random_seed_is_printed_to_stderr(capsys):
    main([])
    err = capsys.readouterr().err
    assert err.startswith("seed=")


def test_start_without_timezone_is_rejected(capsys):
    with pytest.raises(SystemExit):
        main(["--start", "2026-12-01T09:00:00"])
    assert "timezone" in capsys.readouterr().err
