from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Annotated, Any, Literal

from domain.incident import IncidentState, Severity
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PlainSerializer,
    PlainValidator,
    StrictBool,
    StrictInt,
    field_validator,
)

_SCHEMA_VERSION_RE = re.compile(r"^\d+\.\d+$")


def format_utc_timestamp(value: datetime) -> str:
    """Format a timezone-aware datetime as canonical UTC ISO-8601 ending in 'Z'."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("datetime value must be timezone-aware")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _require_tz_aware(value: Any) -> datetime:
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value)
    elif isinstance(value, datetime):
        parsed = value
    else:
        raise TypeError("datetime value must be a datetime or ISO-8601 string")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("datetime value must be timezone-aware")
    return parsed.astimezone(UTC)


def _require_non_empty(value: str) -> str:
    if not value.strip():
        raise ValueError("value must be a non-empty string")
    return value


def _validate_schema_version(value: str) -> str:
    if not _SCHEMA_VERSION_RE.match(value):
        raise ValueError(f"schema_version must match '<major>.<minor>' (got {value!r})")
    return value


def _freeze_str_mapping(value: Any) -> Mapping[str, str]:
    if not isinstance(value, Mapping):
        raise TypeError("value must be a mapping of str to str")
    copied: dict[str, str] = {}
    for k, v in value.items():
        if not isinstance(k, str) or not isinstance(v, str):
            raise TypeError("mapping keys and values must be strings")
        copied[k] = v
    return MappingProxyType(copied)


UtcDateTime = Annotated[
    datetime,
    PlainValidator(_require_tz_aware),
    PlainSerializer(format_utc_timestamp, return_type=str),
]

FrozenStrMapping = Annotated[
    Mapping[str, str],
    PlainValidator(_freeze_str_mapping),
    PlainSerializer(lambda m: dict(m), return_type=dict[str, str]),
]


class MeshEvent(BaseModel):
    """Base wire contract for all events crossing the Incident Response Mesh bus."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    event_id: str
    event_type: str
    schema_version: str = "1.0"
    incident_id: str
    causation_id: str
    produced_by: str
    occurred_at: UtcDateTime

    @field_validator(
        "event_id", "event_type", "incident_id", "causation_id", "produced_by"
    )
    @classmethod
    def _validate_required_strings(cls, value: str) -> str:
        return _require_non_empty(value)

    @field_validator("schema_version")
    @classmethod
    def _validate_version(cls, value: str) -> str:
        return _validate_schema_version(value)


class AlertReceived(MeshEvent):
    event_type: Literal["AlertReceived"] = "AlertReceived"
    schema_version: Literal["1.0"] = "1.0"
    alertname: str
    namespace: str
    service: str
    fingerprint: str
    severity: Severity
    fired_at: UtcDateTime
    labels: FrozenStrMapping = Field(default_factory=lambda: MappingProxyType({}))
    annotations: FrozenStrMapping = Field(default_factory=lambda: MappingProxyType({}))

    @field_validator("alertname", "namespace", "service", "fingerprint")
    @classmethod
    def _validate_alert_fields(cls, value: str) -> str:
        return _require_non_empty(value)


class IncidentCreated(MeshEvent):
    event_type: Literal["IncidentCreated"] = "IncidentCreated"
    schema_version: Literal["1.0"] = "1.0"
    fingerprint: str
    severity: Severity
    initial_state: IncidentState = IncidentState.DETECTED
    source_alert_count: StrictInt = Field(ge=1)

    @field_validator("fingerprint")
    @classmethod
    def _validate_fingerprint(cls, value: str) -> str:
        return _require_non_empty(value)


class IncidentTransitioned(MeshEvent):
    event_type: Literal["IncidentTransitioned"] = "IncidentTransitioned"
    schema_version: Literal["1.0"] = "1.0"
    from_state: IncidentState
    to_state: IncidentState
    actor: str
    reason: str | None = None
    lease_fence: StrictInt | None = Field(default=None, ge=1)

    @field_validator("actor")
    @classmethod
    def _validate_actor(cls, value: str) -> str:
        return _require_non_empty(value)


class EvidenceAttached(MeshEvent):
    event_type: Literal["EvidenceAttached"] = "EvidenceAttached"
    schema_version: Literal["1.0"] = "1.0"
    ref_id: str
    kind: str
    uri: str
    summary: str = ""
    collected_at: UtcDateTime

    @field_validator("ref_id", "kind", "uri")
    @classmethod
    def _validate_evidence_fields(cls, value: str) -> str:
        return _require_non_empty(value)


class ActionRequested(MeshEvent):
    event_type: Literal["ActionRequested"] = "ActionRequested"
    schema_version: Literal["1.0"] = "1.0"
    action_id: str
    plan_id: str
    action: str
    target_namespace: str
    target_service: str
    lease_fence: StrictInt = Field(ge=1)

    @field_validator(
        "action_id", "plan_id", "action", "target_namespace", "target_service"
    )
    @classmethod
    def _validate_action_fields(cls, value: str) -> str:
        return _require_non_empty(value)


class ActionResult(MeshEvent):
    event_type: Literal["ActionResult"] = "ActionResult"
    schema_version: Literal["1.0"] = "1.0"
    action_id: str
    plan_id: str
    succeeded: StrictBool
    summary: str
    output_ref: str | None = None
    error: str | None = None

    @field_validator("action_id", "plan_id", "summary")
    @classmethod
    def _validate_result_fields(cls, value: str) -> str:
        return _require_non_empty(value)


class ApprovalRequested(MeshEvent):
    event_type: Literal["ApprovalRequested"] = "ApprovalRequested"
    schema_version: Literal["1.0"] = "1.0"
    approval_id: str
    plan_id: str
    summary: str
    actions: tuple[str, ...]
    requested_by: str

    @field_validator("approval_id", "plan_id", "summary", "requested_by")
    @classmethod
    def _validate_approval_fields(cls, value: str) -> str:
        return _require_non_empty(value)

    @field_validator("actions")
    @classmethod
    def _validate_actions(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not value or any(not item.strip() for item in value):
            raise ValueError("actions must contain at least one non-empty action")
        return value


class ApprovalDecided(MeshEvent):
    event_type: Literal["ApprovalDecided"] = "ApprovalDecided"
    schema_version: Literal["1.0"] = "1.0"
    approval_id: str
    plan_id: str
    approved: StrictBool
    decided_by: str
    reason: str | None = None

    @field_validator("approval_id", "plan_id", "decided_by")
    @classmethod
    def _validate_decision_fields(cls, value: str) -> str:
        return _require_non_empty(value)
