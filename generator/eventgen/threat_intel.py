"""Static reference data for the generator: IP ranges, a known-bad IP list
and approximate country locations.

All external IPs come from RFC 5737 documentation ranges, which are reserved
and never routed on the internet, so this project never flags a real person's IP.
"""

import math
from ipaddress import IPv4Address, IPv4Network, ip_address

# --- IP ranges -------------------------------------------------------------
INTERNAL_NET = IPv4Network("10.0.0.0/16")          # company network
NORMAL_EXTERNAL_NET = IPv4Network("198.51.100.0/25")  # users working from home etc. (.1-.126)
ATTACKER_NET = IPv4Network("192.0.2.0/24")         # brute-force sources (NOT on the bad list)
THREAT_INTEL_NET = IPv4Network("203.0.113.0/24")   # where known-bad IPs come from

# A small "threat intel feed": specific IPs known to be malicious (e.g. C2 servers).
# Later this becomes a lookup tool the agent can call.
KNOWN_BAD_IPS: frozenset[IPv4Address] = frozenset(
    IPv4Address(ip) for ip in ("203.0.113.66", "203.0.113.77", "203.0.113.99", "203.0.113.150")
)


def is_known_bad(ip: str | IPv4Address) -> bool:
    return ip_address(str(ip)) in KNOWN_BAD_IPS


# Known-GOOD: the company's own VPN exit IPs, and the country each one exits in.
# Kept outside NORMAL_EXTERNAL_NET (upper half of 198.51.100.0/24) so a random
# "normal" IP can never collide with one. Later also a lookup tool for the agent.
CORPORATE_VPN_EGRESS: dict[IPv4Address, str] = {
    IPv4Address("198.51.100.200"): "DE",
    IPv4Address("198.51.100.201"): "US",
}


def is_corporate_vpn(ip: str | IPv4Address) -> bool:
    return ip_address(str(ip)) in CORPORATE_VPN_EGRESS


# --- Geography -------------------------------------------------------------
# Approximate country centres as (latitude, longitude). Good enough for
# "could anyone travel this far in 20 minutes?" checks.
COUNTRY_COORDS: dict[str, tuple[float, float]] = {
    "IL": (31.0, 34.9),
    "US": (39.8, -98.6),
    "DE": (51.2, 10.4),
    "GB": (54.0, -2.0),
    "FR": (46.6, 2.2),
    "JP": (36.2, 138.3),
    "IN": (22.0, 79.0),
    "BR": (-14.2, -51.9),
    "AU": (-25.3, 133.8),
}

EARTH_RADIUS_KM = 6371.0


def haversine_km(a: tuple[float, float], b: tuple[float, float]) -> float:
    """Great-circle distance in km between two (lat, lon) points."""
    lat1, lon1 = map(math.radians, a)
    lat2, lon2 = map(math.radians, b)
    h = (
        math.sin((lat2 - lat1) / 2) ** 2
        + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    )
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(h))


def country_distance_km(c1: str, c2: str) -> float:
    return haversine_km(COUNTRY_COORDS[c1], COUNTRY_COORDS[c2])
