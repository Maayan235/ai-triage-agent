"""Tests for the Event and GroundTruthLabel models."""

import json
from datetime import datetime, timedelta, timezone
from uuid import UUID

import pytest
from pydantic import ValidationError

from eventgen.labels import GroundTruthLabel
from eventgen.schema import Event, EventType

UTC_NOON = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)


def make_event(**overrides) -> Event:
    """A valid event; each test overrides only the field it cares about."""
    fields = dict(timestamp=UTC_NOON, event_type="login_success", user="alice",
                  src_ip="198.51.100.10", country="IL")
    fields.update(overrides)
    return Event(**fields)


# --- Valid events ----------------------------------------------------------------
def test_valid_event_gets_a_uuid4_event_id():
    e = make_event()
    assert isinstance(e.event_id, UUID) and e.event_id.version == 4


def test_each_event_gets_a_different_event_id():
    assert make_event().event_id != make_event().event_id


def test_event_type_string_is_converted_to_enum():
    assert make_event().event_type is EventType.LOGIN_SUCCESS


def test_dst_ip_is_optional_and_details_default_to_empty():
    e = make_event()
    assert e.dst_ip is None and e.details == {}


def test_ipv6_addresses_are_accepted():
    assert str(make_event(src_ip="2001:db8::1").src_ip) == "2001:db8::1"


# --- Timestamps ------------------------------------------------------------------
def test_naive_timestamp_is_rejected():
    with pytest.raises(ValidationError, match="timezone"):
        make_event(timestamp=datetime(2026, 12, 1, 12, 0))


def test_other_timezones_are_converted_to_utc():
    israel = timezone(timedelta(hours=2))
    e = make_event(timestamp=datetime(2026, 12, 1, 14, 0, tzinfo=israel))
    assert e.timestamp == UTC_NOON and e.timestamp.utcoffset() == timedelta(0)


def test_timestamp_serializes_as_iso8601_with_z():
    data = json.loads(make_event().model_dump_json())
    assert data["timestamp"] == "2026-12-01T12:00:00.000Z"


# --- Invalid input -----------------------------------------------------------------
@pytest.mark.parametrize("bad", [
    {"src_ip": "999.1.1.1"},
    {"src_ip": "not-an-ip"},
    {"dst_ip": "10.0.0"},
    {"country": "il"},
    {"country": "ISR"},
    {"country": ""},
    {"user": ""},
    {"event_type": "brute_force"},   # attacks aren't event types
    {"event_id": "not-a-uuid"},
])
def test_invalid_field_values_are_rejected(bad):
    with pytest.raises(ValidationError):
        make_event(**bad)


def test_unknown_fields_are_rejected():
    with pytest.raises(ValidationError, match="Extra inputs"):
        make_event(severity="high")


def test_events_are_immutable():
    e = make_event()
    with pytest.raises(ValidationError):
        e.user = "mallory"


# --- Serialization -------------------------------------------------------------------
def test_json_round_trip_gives_an_equal_event():
    e = make_event(dst_ip="10.0.1.10", details={"path": "/hr/handbook.pdf"})
    assert Event.model_validate_json(e.model_dump_json()) == e


# --- Labels stay separate -------------------------------------------------------------
def test_event_and_label_share_only_event_id():
    assert set(Event.model_fields) & set(GroundTruthLabel.model_fields) == {"event_id"}


@pytest.mark.parametrize("mitre,ok", [
    ("T1110", True), ("T1078.003", True), (None, True),
    ("t1110", False), ("T110", False), ("T1110.1", False),
])
def test_label_mitre_id_format(mitre, ok):
    fields = dict(event_id=make_event().event_id, scenario="brute_force",
                  scenario_id=make_event().event_id, expected_severity="medium",
                  expected_mitre=mitre)
    if ok:
        GroundTruthLabel(**fields)
    else:
        with pytest.raises(ValidationError):
            GroundTruthLabel(**fields)
