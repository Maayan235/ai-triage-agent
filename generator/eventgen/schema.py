"""Event schema: what one security event looks like.

This is the ONLY data the triage agent will ever see. Ground-truth answers
(scenario, expected severity) live in labels.py, in a separate record.
"""

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    IPvAnyAddress,
    field_serializer,
    field_validator,
)


class EventType(StrEnum):
    """Closed set of event types. Attacks are built from these normal types:
    there is no 'brute_force' event, only many login_failure events."""

    LOGIN_SUCCESS = "login_success"
    LOGIN_FAILURE = "login_failure"
    FILE_ACCESS = "file_access"
    LOGOUT = "logout"
    PRIVILEGE_CHANGE = "privilege_change"
    NETWORK_CONNECTION = "network_connection"


class Event(BaseModel):
    # extra="forbid": unknown fields are an error, not silently dropped.
    # frozen=True: an Event can't be modified after it's created.
    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: UUID = Field(default_factory=uuid4)
    timestamp: AwareDatetime  # must carry a timezone; naive datetimes are rejected
    event_type: EventType
    user: str = Field(min_length=1)
    src_ip: IPvAnyAddress
    dst_ip: IPvAnyAddress | None = None
    country: str = Field(pattern=r"^[A-Z]{2}$")  # ISO 3166-1 alpha-2, e.g. "IL"
    details: dict[str, Any] = Field(default_factory=dict)

    @field_validator("timestamp")
    @classmethod
    def _normalize_to_utc(cls, value: datetime) -> datetime:
        # Runs after pydantic has checked it's timezone-aware.
        return value.astimezone(timezone.utc)

    @field_serializer("timestamp")
    def _serialize_iso_z(self, value: datetime) -> str:
        # Always the same shape: 2026-11-30T13:30:00.000Z
        return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")
