"""Tests for the scenarios: generic properties for all, specific checks per scenario."""

import random
from datetime import datetime, timezone

import pytest

from eventgen.labels import Scenario, Severity
from eventgen.scenarios import (
    ADMINS,
    IMPOSSIBLE_TRAVEL_MIN_KM,
    SCENARIOS,
    USERS,
    LabeledEvent,
    brute_force,
    corporate_vpn_login,
    impossible_travel,
    normal_session,
    password_typos,
    planned_admin_change,
    privilege_escalation,
    run_all,
    suspicious_outbound,
)
from eventgen.schema import EventType
from eventgen.threat_intel import (
    NORMAL_EXTERNAL_NET,
    country_distance_km,
    is_corporate_vpn,
    is_known_bad,
)

START = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
SEEDS = range(25)  # many seeds so random branches (user, country, counts) all get exercised


def run(fn, seed: int, **kwargs) -> list[LabeledEvent]:
    return fn(random.Random(seed), START, **kwargs)


def types(events: list[LabeledEvent]) -> list[EventType]:
    return [le.event.event_type for le in events]


def severities(events: list[LabeledEvent]) -> list[Severity]:
    return [le.label.expected_severity for le in events]


# --- Properties every scenario must have ------------------------------------------
@pytest.mark.parametrize("scenario", list(SCENARIOS))
@pytest.mark.parametrize("seed", SEEDS)
def test_every_event_has_exactly_one_matching_label(scenario, seed):
    events = run(SCENARIOS[scenario], seed)
    assert events
    ids = [le.event.event_id for le in events]
    assert len(set(ids)) == len(ids)  # no duplicate event_ids
    for le in events:
        assert le.label.event_id == le.event.event_id
        assert le.label.scenario == scenario
    assert len({le.label.scenario_id for le in events}) == 1  # one run = one scenario_id


@pytest.mark.parametrize("scenario", list(SCENARIOS))
@pytest.mark.parametrize("seed", SEEDS)
def test_timestamps_never_go_backwards(scenario, seed):
    times = [le.event.timestamp for le in run(SCENARIOS[scenario], seed)]
    assert times == sorted(times) and times[0] >= START


@pytest.mark.parametrize("scenario", list(SCENARIOS))
def test_same_seed_gives_identical_output(scenario):
    assert run(SCENARIOS[scenario], 42) == run(SCENARIOS[scenario], 42)


def test_every_scenario_is_registered():
    assert set(SCENARIOS) == set(Scenario)


def test_run_all_covers_every_scenario_once():
    labeled = run_all(random.Random(1), START)
    assert {le.label.scenario for le in labeled} == set(Scenario)
    assert len({le.label.scenario_id for le in labeled}) == len(Scenario)


@pytest.mark.parametrize("scenario", [s for s in SCENARIOS if s != Scenario.SUSPICIOUS_OUTBOUND])
@pytest.mark.parametrize("seed", SEEDS)
def test_only_the_outbound_scenario_touches_known_bad_ips(scenario, seed):
    for le in run(SCENARIOS[scenario], seed):
        assert not is_known_bad(le.event.src_ip)
        assert le.event.dst_ip is None or not is_known_bad(le.event.dst_ip)


# --- Attack scenarios -----------------------------------------------------------------
@pytest.mark.parametrize("seed", SEEDS)
def test_normal_session(seed):
    events = run(normal_session, seed)
    t = types(events)
    assert t[0] == EventType.LOGIN_SUCCESS and t[-1] == EventType.LOGOUT
    assert set(t[1:-1]) == {EventType.FILE_ACCESS} and 1 <= len(t[1:-1]) <= 3
    assert set(severities(events)) == {Severity.INFO}
    assert len({le.event.user for le in events}) == 1


@pytest.mark.parametrize("seed", SEEDS)
@pytest.mark.parametrize("with_success", [True, False])
def test_brute_force(seed, with_success):
    events = run(brute_force, seed, with_success=with_success)
    failures = [le for le in events if le.event.event_type == EventType.LOGIN_FAILURE]
    assert 8 <= len(failures) <= 15
    assert len({le.event.src_ip for le in events}) == 1   # one attacker IP
    assert len({le.event.user for le in events}) == 1     # one victim
    assert (events[-1].event.timestamp - START).total_seconds() <= 128  # (15 + 1) * 8s max
    assert all(le.label.expected_severity == Severity.MEDIUM for le in failures)
    assert all(le.label.expected_mitre == "T1110" for le in events)
    if with_success:
        assert events[-1].event.event_type == EventType.LOGIN_SUCCESS
        assert events[-1].label.expected_severity == Severity.HIGH
    else:
        assert len(events) == len(failures)


@pytest.mark.parametrize("seed", SEEDS)
def test_impossible_travel(seed):
    first, second = (le.event for le in run(impossible_travel, seed))
    assert first.user == second.user and first.country != second.country
    hours = (second.timestamp - first.timestamp).total_seconds() / 3600
    speed_kmh = country_distance_km(first.country, second.country) / hours
    assert speed_kmh > 1000
    assert severities(run(impossible_travel, seed)) == [Severity.INFO, Severity.HIGH]


@pytest.mark.parametrize("seed", SEEDS)
def test_privilege_escalation(seed):
    events = run(privilege_escalation, seed)
    login, change = events
    assert change.event.event_type == EventType.PRIVILEGE_CHANGE
    assert change.event.user not in ADMINS
    assert change.event.details["group"] == "Domain Admins"
    assert change.event.details["actor"] == change.event.details["target_user"] == change.event.user
    assert change.label.expected_severity == Severity.HIGH
    assert change.label.expected_mitre == "T1098"


@pytest.mark.parametrize("seed", SEEDS)
def test_suspicious_outbound(seed):
    [le] = run(suspicious_outbound, seed)
    assert is_known_bad(le.event.dst_ip)
    assert le.event.details["dst_port"] == 4444
    assert le.label.expected_severity == Severity.HIGH


# --- Benign lookalikes -------------------------------------------------------------------
@pytest.mark.parametrize("seed", SEEDS)
def test_password_typos_look_like_but_are_not_brute_force(seed):
    events = run(password_typos, seed)
    assert types(events)[-1] == EventType.LOGIN_SUCCESS
    failures = types(events)[:-1]
    assert set(failures) == {EventType.LOGIN_FAILURE} and 3 <= len(failures) <= 4
    user = events[0].event.user
    for le in events:
        assert le.event.src_ip in NORMAL_EXTERNAL_NET   # the user's usual kind of IP
        assert le.event.country == USERS[user]            # from their home country
    assert set(severities(events)) == {Severity.LOW}


@pytest.mark.parametrize("seed", SEEDS)
def test_vpn_login_looks_like_impossible_travel_but_uses_corporate_vpn(seed):
    events = run(corporate_vpn_login, seed)
    home_login, vpn_login = (le.event for le in events)
    assert home_login.country == USERS[home_login.user]
    assert is_corporate_vpn(vpn_login.src_ip) and not is_corporate_vpn(home_login.src_ip)
    # The "travel" is just as impossible as in the attack scenario...
    assert country_distance_km(home_login.country, vpn_login.country) >= IMPOSSIBLE_TRAVEL_MIN_KM
    # ...but it's benign, and the event itself gives no "vpn" hint.
    assert "vpn" not in str(vpn_login.details).lower()
    assert severities(events) == [Severity.INFO, Severity.LOW]


def test_users_spread_over_all_three_kafka_partitions():
    # librdkafka's default partitioner is crc32(key) % partitions; the key is the user.
    import zlib
    from collections import Counter
    per_partition = Counter(zlib.crc32(u.encode()) % 3 for u in USERS)
    assert len(USERS) == 20
    assert set(per_partition) == {0, 1, 2}
    assert max(per_partition.values()) - min(per_partition.values()) <= 1


def test_every_home_country_has_coordinates():
    from eventgen.threat_intel import COUNTRY_COORDS
    assert set(USERS.values()) <= set(COUNTRY_COORDS)


@pytest.mark.parametrize("user", sorted(USERS))
def test_every_user_has_a_far_away_vpn_exit(user):
    # Otherwise corporate_vpn_login would crash on rng.choice([]) for this user.
    from eventgen.threat_intel import CORPORATE_VPN_EGRESS
    assert any(country_distance_km(USERS[user], c) >= IMPOSSIBLE_TRAVEL_MIN_KM
               for c in CORPORATE_VPN_EGRESS.values())


@pytest.mark.parametrize("seed", SEEDS)
def test_planned_admin_change_looks_like_but_is_not_privilege_escalation(seed):
    events = run(planned_admin_change, seed)
    login, change = events
    d = change.event.details
    assert change.event.event_type == EventType.PRIVILEGE_CHANGE
    assert change.event.user in ADMINS and d["actor"] == change.event.user
    assert d["target_user"] != d["actor"] and d["target_user"] not in ADMINS
    assert d["group"] != "Domain Admins"
    assert d["change_ticket"].startswith("CHG-")
    assert severities(events) == [Severity.INFO, Severity.LOW]
    assert change.label.expected_mitre is None
