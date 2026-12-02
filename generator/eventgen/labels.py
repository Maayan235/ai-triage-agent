"""Ground-truth labels: the "answer key" for each event.

Kept in a SEPARATE record keyed by event_id, never inside the Event,
so the triage agent can't see them. Evals join labels to verdicts later.
"""

from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class Severity(StrEnum):
    INFO = "info"
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class Scenario(StrEnum):
    NORMAL_SESSION = "normal_session"
    BRUTE_FORCE = "brute_force"
    IMPOSSIBLE_TRAVEL = "impossible_travel"
    PRIVILEGE_ESCALATION = "privilege_escalation"
    SUSPICIOUS_OUTBOUND = "suspicious_outbound"
    # Benign lookalikes: same shape as an attack, but benign on closer inspection.
    BENIGN_PASSWORD_TYPOS = "benign_password_typos"
    BENIGN_VPN_LOGIN = "benign_vpn_login"
    BENIGN_ADMIN_CHANGE = "benign_admin_change"


class GroundTruthLabel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: UUID  # joins to Event.event_id
    scenario: Scenario
    scenario_id: UUID  # shared by all events of one scenario run
    expected_severity: Severity  # per event; scenario-level can be derived (e.g. max)
    expected_mitre: str | None = Field(default=None, pattern=r"^T\d{4}(\.\d{3})?$")
