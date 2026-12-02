"""Tests for `python -m eventgen` (calls main() directly; capsys captures the output)."""

import json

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


def test_without_seed_a_random_seed_is_printed_to_stderr(capsys):
    main([])
    err = capsys.readouterr().err
    assert err.startswith("seed=")


def test_start_without_timezone_is_rejected(capsys):
    with pytest.raises(SystemExit):
        main(["--start", "2026-12-01T09:00:00"])
    assert "timezone" in capsys.readouterr().err
