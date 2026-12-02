"""Normal-activity and attack scenarios.

Each scenario function takes a seeded random.Random and a start time and returns
a list of LabeledEvent: the Event (what the agent sees) paired with its
GroundTruthLabel (the answer key, kept separate).

Same seed + same start time => exactly the same output, including UUIDs.
"""

import random
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from ipaddress import IPv4Address, IPv4Network
from typing import Any

from .labels import GroundTruthLabel, Scenario, Severity
from .schema import Event, EventType
from .threat_intel import (
    ATTACKER_NET,
    CORPORATE_VPN_EGRESS,
    COUNTRY_COORDS,
    INTERNAL_NET,
    KNOWN_BAD_IPS,
    NORMAL_EXTERNAL_NET,
    country_distance_km,
)

# --- Fake organisation -----------------------------------------------------
# 50 ordinary users, grouped by home country. The user is also the Kafka message key;
# with this many users the keys spread over the partitions naturally (names are NOT
# picked to fit any partition count). Avoid "role" names like mallory/eve/sybil:
# an LLM might treat the name itself as a sign of an attack.
USERS_BY_COUNTRY: dict[str, list[str]] = {
    "IL": ["alice", "yara", "yossi", "maya", "noa", "amir", "tamar"],
    "US": ["bob", "judy", "frank", "emily", "jason", "megan"],
    "DE": ["carol", "heidi", "jonas", "lena", "felix", "anna"],
    "GB": ["dave", "grace", "oliver", "harry", "chloe"],
    "FR": ["daniel", "nina", "camille", "hugo", "ines"],
    "JP": ["erin", "hana", "kenji", "yuki", "sota"],
    "IN": ["priya", "raj", "ananya", "arjun", "kavya"],
    "BR": ["lucas", "gabriel", "beatriz", "rafael", "julia"],
    "AU": ["emma", "jack", "olivia", "noah", "ruby", "liam"],
}
USERS: dict[str, str] = {  # user -> home country
    user: country for country, users in USERS_BY_COUNTRY.items() for user in users
}
ADMINS: frozenset[str] = frozenset({"dave", "kenji", "megan"})
NON_ADMINS: list[str] = sorted(set(USERS) - ADMINS)

FILE_SERVER = IPv4Address("10.0.1.10")
DOMAIN_CONTROLLER = IPv4Address("10.0.0.5")
FILES = ["/finance/q3-report.xlsx", "/hr/handbook.pdf", "/eng/roadmap.md", "/shared/notes.txt"]

IMPOSSIBLE_TRAVEL_MIN_KM = 1000.0


@dataclass(frozen=True)
class LabeledEvent:
    event: Event
    label: GroundTruthLabel


# --- Helpers -----------------------------------------------------------------
def _seeded_uuid(rng: random.Random) -> uuid.UUID:
    # uuid4() uses the OS's randomness, so it's different every run.
    # Building the UUID from rng makes it reproducible for a given seed.
    return uuid.UUID(int=rng.getrandbits(128), version=4)


def _random_ip(rng: random.Random, net: IPv4Network) -> IPv4Address:
    # Skip the network address (.0) and the broadcast address (last one).
    return net.network_address + rng.randint(1, net.num_addresses - 2)


def _random_user(rng: random.Random, candidates: list[str] | None = None) -> tuple[str, str]:
    user = rng.choice(candidates if candidates is not None else sorted(USERS))
    return user, USERS[user]


class _ScenarioBuilder:
    """Collects events for one scenario run and labels each one as it's added."""

    def __init__(self, rng: random.Random, scenario: Scenario) -> None:
        self.rng = rng
        self.scenario = scenario
        self.scenario_id = _seeded_uuid(rng)
        self.events: list[LabeledEvent] = []

    def add(self, severity: Severity, mitre: str | None = None, **event_fields: Any) -> None:
        event = Event(event_id=_seeded_uuid(self.rng), **event_fields)
        label = GroundTruthLabel(
            event_id=event.event_id,
            scenario=self.scenario,
            scenario_id=self.scenario_id,
            expected_severity=severity,
            expected_mitre=mitre,
        )
        self.events.append(LabeledEvent(event, label))


# --- Scenarios -----------------------------------------------------------------
def normal_session(rng: random.Random, start: datetime) -> list[LabeledEvent]:
    """login_success -> 1-3 file_access -> logout. All benign."""
    b = _ScenarioBuilder(rng, Scenario.NORMAL_SESSION)
    user, home = _random_user(rng)
    src = _random_ip(rng, NORMAL_EXTERNAL_NET)
    t = start

    b.add(Severity.INFO, timestamp=t, event_type=EventType.LOGIN_SUCCESS, user=user,
          src_ip=src, country=home, details={"method": rng.choice(["password+mfa", "sso"])})
    for _ in range(rng.randint(1, 3)):
        t += timedelta(seconds=rng.randint(30, 600))
        b.add(Severity.INFO, timestamp=t, event_type=EventType.FILE_ACCESS, user=user,
              src_ip=src, dst_ip=FILE_SERVER, country=home,
              details={"path": rng.choice(FILES), "action": "read"})
    t += timedelta(seconds=rng.randint(60, 1800))
    b.add(Severity.INFO, timestamp=t, event_type=EventType.LOGOUT, user=user,
          src_ip=src, country=home)
    return b.events


def brute_force(rng: random.Random, start: datetime,
                with_success: bool | None = None) -> list[LabeledEvent]:
    """8-15 failed logins from one IP against one user within ~2 minutes,
    optionally followed by a successful login (the attacker got in).
    with_success=None means "decide randomly"."""
    b = _ScenarioBuilder(rng, Scenario.BRUTE_FORCE)
    user, home = _random_user(rng)
    attacker_ip = _random_ip(rng, ATTACKER_NET)
    attacker_country = rng.choice(sorted(c for c in COUNTRY_COORDS if c != home))
    if with_success is None:
        with_success = rng.random() < 0.5
    t = start

    for _ in range(rng.randint(8, 15)):
        t += timedelta(seconds=rng.uniform(1, 8))
        b.add(Severity.MEDIUM, "T1110", timestamp=t, event_type=EventType.LOGIN_FAILURE,
              user=user, src_ip=attacker_ip, country=attacker_country,
              details={"method": "password", "reason": "invalid_password"})
    if with_success:
        t += timedelta(seconds=rng.uniform(1, 8))
        b.add(Severity.HIGH, "T1110", timestamp=t, event_type=EventType.LOGIN_SUCCESS,
              user=user, src_ip=attacker_ip, country=attacker_country,
              details={"method": "password"})
    return b.events


def impossible_travel(rng: random.Random, start: datetime) -> list[LabeledEvent]:
    """Login from the user's home country, then 10-30 minutes later a login
    from a country at least 1000 km away (needs > 2000 km/h travel)."""
    b = _ScenarioBuilder(rng, Scenario.IMPOSSIBLE_TRAVEL)
    user, home = _random_user(rng)
    far_away = sorted(c for c in COUNTRY_COORDS
                      if country_distance_km(home, c) >= IMPOSSIBLE_TRAVEL_MIN_KM)
    other_country = rng.choice(far_away)

    b.add(Severity.INFO, timestamp=start, event_type=EventType.LOGIN_SUCCESS, user=user,
          src_ip=_random_ip(rng, NORMAL_EXTERNAL_NET), country=home,
          details={"method": "password+mfa"})
    later = start + timedelta(minutes=rng.randint(10, 30))
    b.add(Severity.HIGH, "T1078", timestamp=later, event_type=EventType.LOGIN_SUCCESS,
          user=user, src_ip=_random_ip(rng, NORMAL_EXTERNAL_NET), country=other_country,
          details={"method": "password"})
    return b.events


def privilege_escalation(rng: random.Random, start: datetime) -> list[LabeledEvent]:
    """A non-admin logs in from their workstation, then adds themselves
    to Domain Admins."""
    b = _ScenarioBuilder(rng, Scenario.PRIVILEGE_ESCALATION)
    user, home = _random_user(rng, NON_ADMINS)
    workstation = _random_ip(rng, INTERNAL_NET)

    b.add(Severity.INFO, timestamp=start, event_type=EventType.LOGIN_SUCCESS, user=user,
          src_ip=workstation, dst_ip=DOMAIN_CONTROLLER, country=home,
          details={"method": "password"})
    later = start + timedelta(minutes=rng.randint(1, 10))
    b.add(Severity.HIGH, "T1098", timestamp=later, event_type=EventType.PRIVILEGE_CHANGE,
          user=user, src_ip=workstation, dst_ip=DOMAIN_CONTROLLER, country=home,
          details={"action": "add_to_group", "group": "Domain Admins",
                   "target_user": user, "actor": user})
    return b.events


def suspicious_outbound(rng: random.Random, start: datetime) -> list[LabeledEvent]:
    """An internal host sends a large upload to a known-bad IP on port 4444."""
    b = _ScenarioBuilder(rng, Scenario.SUSPICIOUS_OUTBOUND)
    user, home = _random_user(rng)

    b.add(Severity.HIGH, "T1071", timestamp=start, event_type=EventType.NETWORK_CONNECTION,
          user=user, src_ip=_random_ip(rng, INTERNAL_NET),
          dst_ip=rng.choice(sorted(KNOWN_BAD_IPS)), country=home,
          details={"protocol": "tcp", "dst_port": 4444, "process": "powershell.exe",
                   "bytes_out": rng.randint(5_000_000, 50_000_000),
                   "bytes_in": rng.randint(1_000, 20_000)})
    return b.events


# --- Benign lookalikes ----------------------------------------------------------
# Same shape as an attack, benign on closer inspection. They test the agent's
# judgment rather than keyword matching, so the events carry no "benign" hint:
# the clues are in the numbers, the IPs (lookup needed) and the people involved.
def password_typos(rng: random.Random, start: datetime) -> list[LabeledEvent]:
    """Looks like brute force, but: only 3-4 slow failures from the user's
    usual IP range and home country, then a successful login."""
    b = _ScenarioBuilder(rng, Scenario.BENIGN_PASSWORD_TYPOS)
    user, home = _random_user(rng)
    src = _random_ip(rng, NORMAL_EXTERNAL_NET)
    t = start

    for _ in range(rng.randint(3, 4)):
        b.add(Severity.LOW, timestamp=t, event_type=EventType.LOGIN_FAILURE, user=user,
              src_ip=src, country=home,
              details={"method": "password", "reason": "invalid_password"})
        t += timedelta(seconds=rng.uniform(5, 30))
    b.add(Severity.LOW, timestamp=t, event_type=EventType.LOGIN_SUCCESS, user=user,
          src_ip=src, country=home, details={"method": "password+mfa"})
    return b.events


def corporate_vpn_login(rng: random.Random, start: datetime) -> list[LabeledEvent]:
    """Looks like impossible travel, but the far-away login comes from one of
    the company's own VPN exit IPs."""
    b = _ScenarioBuilder(rng, Scenario.BENIGN_VPN_LOGIN)
    user, home = _random_user(rng)
    vpn_ip, vpn_country = rng.choice(sorted(
        (ip, country) for ip, country in CORPORATE_VPN_EGRESS.items()
        if country_distance_km(home, country) >= IMPOSSIBLE_TRAVEL_MIN_KM
    ))

    b.add(Severity.INFO, timestamp=start, event_type=EventType.LOGIN_SUCCESS, user=user,
          src_ip=_random_ip(rng, NORMAL_EXTERNAL_NET), country=home,
          details={"method": "password+mfa"})
    later = start + timedelta(minutes=rng.randint(10, 30))
    b.add(Severity.LOW, timestamp=later, event_type=EventType.LOGIN_SUCCESS, user=user,
          src_ip=vpn_ip, country=vpn_country, details={"method": "password+mfa"})
    return b.events


def planned_admin_change(rng: random.Random, start: datetime) -> list[LabeledEvent]:
    """Looks like privilege escalation, but: the actor really is an admin, the
    target is someone else, the group isn't Domain Admins, and there's a
    change ticket."""
    b = _ScenarioBuilder(rng, Scenario.BENIGN_ADMIN_CHANGE)
    admin, home = _random_user(rng, sorted(ADMINS))
    target = rng.choice(NON_ADMINS)
    workstation = _random_ip(rng, INTERNAL_NET)

    b.add(Severity.INFO, timestamp=start, event_type=EventType.LOGIN_SUCCESS, user=admin,
          src_ip=workstation, dst_ip=DOMAIN_CONTROLLER, country=home,
          details={"method": "password+mfa"})
    later = start + timedelta(minutes=rng.randint(1, 10))
    b.add(Severity.LOW, timestamp=later, event_type=EventType.PRIVILEGE_CHANGE, user=admin,
          src_ip=workstation, dst_ip=DOMAIN_CONTROLLER, country=home,
          details={"action": "add_to_group",
                   "group": rng.choice(["Helpdesk Operators", "Backup Operators", "Server Admins"]),
                   "target_user": target, "actor": admin,
                   "change_ticket": f"CHG-{rng.randint(10000, 99999)}"})
    return b.events


# --- Registry ------------------------------------------------------------------
ScenarioFn = Callable[[random.Random, datetime], list[LabeledEvent]]

SCENARIOS: dict[Scenario, ScenarioFn] = {
    Scenario.NORMAL_SESSION: normal_session,
    Scenario.BRUTE_FORCE: brute_force,
    Scenario.IMPOSSIBLE_TRAVEL: impossible_travel,
    Scenario.PRIVILEGE_ESCALATION: privilege_escalation,
    Scenario.SUSPICIOUS_OUTBOUND: suspicious_outbound,
    Scenario.BENIGN_PASSWORD_TYPOS: password_typos,
    Scenario.BENIGN_VPN_LOGIN: corporate_vpn_login,
    Scenario.BENIGN_ADMIN_CHANGE: planned_admin_change,
}


def run_all(rng: random.Random, start: datetime,
            gap: timedelta = timedelta(minutes=5)) -> list[LabeledEvent]:
    """Run every scenario once, each starting `gap` after the previous one."""
    out: list[LabeledEvent] = []
    for i, scenario_fn in enumerate(SCENARIOS.values()):
        out.extend(scenario_fn(rng, start + i * gap))
    return out


def run_all_ending_at(seed: int, end: datetime) -> list[LabeledEvent]:
    """Like run_all, but timed so the LAST event is exactly at `end` (e.g. now),
    so no event has a timestamp in the future.

    All times in a batch are relative to its start, so we generate once to
    measure the span, then replay the same seed starting at `end - span`.
    event_ids depend only on the seed, so they're the same as run_all's.
    """
    probe = run_all(random.Random(seed), end)
    span = max(le.event.timestamp for le in probe) - end
    return run_all(random.Random(seed), end - span)
