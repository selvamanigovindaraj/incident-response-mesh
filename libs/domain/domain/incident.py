from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Any, Literal
from uuid import uuid4

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PlainSerializer,
    PlainValidator,
    field_validator,
    model_validator,
)


def _freeze_str_mapping(value: Any) -> Mapping[str, str]:
    if not isinstance(value, Mapping):
        raise TypeError("value must be a mapping of str to str")
    copied: dict[str, str] = {}
    for k, v in value.items():
        if not isinstance(k, str) or not isinstance(v, str):
            raise TypeError("mapping keys and values must be strings")
        copied[k] = v
    return MappingProxyType(copied)


FrozenStrMapping = Annotated[
    Mapping[str, str],
    PlainValidator(_freeze_str_mapping),
    PlainSerializer(lambda m: dict(m), return_type=dict[str, str]),
]


def _require_tz_aware(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("datetime value must be timezone-aware")
    return value


def _require_non_empty(value: str) -> str:
    if not value.strip():
        raise ValueError("value must be a non-empty string")
    return value


class IncidentState(StrEnum):
    DETECTED = "DETECTED"
    TRIAGING = "TRIAGING"
    DIAGNOSED = "DIAGNOSED"
    REMEDIATION_PROPOSED = "REMEDIATION_PROPOSED"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    REMEDIATING = "REMEDIATING"
    RESOLVED = "RESOLVED"
    ESCALATED = "ESCALATED"
    ABANDONED = "ABANDONED"


TERMINAL_STATES: frozenset[IncidentState] = frozenset(
    {IncidentState.RESOLVED, IncidentState.ABANDONED}
)

ACTIVE_STATES: frozenset[IncidentState] = frozenset(
    {
        IncidentState.DETECTED,
        IncidentState.TRIAGING,
        IncidentState.DIAGNOSED,
        IncidentState.REMEDIATION_PROPOSED,
        IncidentState.AWAITING_APPROVAL,
        IncidentState.REMEDIATING,
    }
)


class Severity(StrEnum):
    SEV1 = "SEV1"
    SEV2 = "SEV2"
    SEV3 = "SEV3"
    SEV4 = "SEV4"


class SourceAlert(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    alertname: str
    namespace: str
    service: str
    fired_at: datetime
    labels: FrozenStrMapping = Field(default_factory=lambda: MappingProxyType({}))
    annotations: FrozenStrMapping = Field(default_factory=lambda: MappingProxyType({}))

    @field_validator("alertname", "namespace", "service")
    @classmethod
    def _validate_non_empty(cls, value: str) -> str:
        return _require_non_empty(value)

    @field_validator("fired_at")
    @classmethod
    def _validate_fired_at(cls, value: datetime) -> datetime:
        return _require_tz_aware(value)


class EvidenceRef(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    ref_id: str
    kind: str
    uri: str
    summary: str = ""
    collected_at: datetime

    @field_validator("ref_id", "kind", "uri")
    @classmethod
    def _validate_non_empty(cls, value: str) -> str:
        return _require_non_empty(value)

    @field_validator("collected_at")
    @classmethod
    def _validate_collected_at(cls, value: datetime) -> datetime:
        return _require_tz_aware(value)


class OwnerLease(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    owner_id: str
    token: str
    fence: int = Field(ge=1)
    expires_at: datetime

    @field_validator("owner_id", "token")
    @classmethod
    def _validate_non_empty(cls, value: str) -> str:
        return _require_non_empty(value)

    @field_validator("expires_at")
    @classmethod
    def _validate_expires_at(cls, value: datetime) -> datetime:
        return _require_tz_aware(value)

    def is_valid_at(self, now: datetime) -> bool:
        _require_tz_aware(now)
        return (
            self.expires_at.astimezone(UTC) > now.astimezone(UTC)
            and self.fence >= 1
            and bool(self.token.strip())
        )


class RemediationPlan(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    plan_id: str
    summary: str
    actions: tuple[str, ...]
    approved_by: str | None = None
    approved_at: datetime | None = None
    policy_passed: bool = False

    @field_validator("plan_id", "summary")
    @classmethod
    def _validate_non_empty(cls, value: str) -> str:
        return _require_non_empty(value)

    @field_validator("actions")
    @classmethod
    def _validate_actions(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not value or any(not action.strip() for action in value):
            raise ValueError("actions must contain at least one non-empty action")
        return value

    @field_validator("approved_by")
    @classmethod
    def _validate_approved_by(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("approved_by must be non-empty when provided")
        return value

    @field_validator("approved_at")
    @classmethod
    def _validate_approved_at(cls, value: datetime | None) -> datetime | None:
        return _require_tz_aware(value) if value is not None else None

    @model_validator(mode="after")
    def _validate_approval_pair(self) -> RemediationPlan:
        has_by = self.approved_by is not None and bool(self.approved_by.strip())
        has_at = self.approved_at is not None
        if has_by != has_at:
            raise ValueError(
                "approved_by and approved_at must either both be set or both be None"
            )
        return self

    @property
    def is_approved(self) -> bool:
        return (
            self.approved_by is not None
            and bool(self.approved_by.strip())
            and self.approved_at is not None
        )


class Incident(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str
    fingerprint: str
    severity: Severity
    state: IncidentState = IncidentState.DETECTED
    evidence_refs: tuple[EvidenceRef, ...] = ()
    owner_lease: OwnerLease | None = None
    remediation_plan: RemediationPlan | None = None
    source_alerts: tuple[SourceAlert, ...] = ()
    created_at: datetime
    updated_at: datetime
    last_seen_at: datetime
    resolved_at: datetime | None = None
    abandoned_at: datetime | None = None
    escalation_reason: str | None = None
    abandonment_reason: str | None = None

    @field_validator("id", "fingerprint")
    @classmethod
    def _validate_non_empty(cls, value: str) -> str:
        return _require_non_empty(value)

    @field_validator("created_at", "updated_at", "last_seen_at")
    @classmethod
    def _validate_required_timestamps(cls, value: datetime) -> datetime:
        return _require_tz_aware(value)

    @field_validator("resolved_at", "abandoned_at")
    @classmethod
    def _validate_optional_timestamps(cls, value: datetime | None) -> datetime | None:
        return _require_tz_aware(value) if value is not None else None


class TransitionContext(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    now: datetime
    actor: str
    reason: str | None = None
    owner_lease: OwnerLease | None = None
    evidence_refs: tuple[EvidenceRef, ...] = ()
    remediation_plan: RemediationPlan | None = None

    @field_validator("now")
    @classmethod
    def _validate_now(cls, value: datetime) -> datetime:
        return _require_tz_aware(value)

    @field_validator("actor")
    @classmethod
    def _validate_actor(cls, value: str) -> str:
        return _require_non_empty(value)


class IncidentDomainError(Exception):
    """Base error for Incident domain violations."""


class InvalidTransitionError(IncidentDomainError):
    """Raised when a requested incident state transition is not permitted."""

    def __init__(
        self,
        incident_id: str,
        from_state: IncidentState,
        to_state: IncidentState,
        message: str | None = None,
    ) -> None:
        self.incident_id = incident_id
        self.from_state = from_state
        self.to_state = to_state
        detail = (
            message
            or f"Invalid transition for incident '{incident_id}': {from_state} -> {to_state}"
        )
        super().__init__(detail)


class TerminalStateError(InvalidTransitionError):
    """Raised when attempting any transition out of a terminal state."""

    def __init__(
        self,
        incident_id: str,
        from_state: IncidentState,
        to_state: IncidentState,
    ) -> None:
        super().__init__(
            incident_id=incident_id,
            from_state=from_state,
            to_state=to_state,
            message=(
                f"Cannot transition incident '{incident_id}' out of terminal state "
                f"{from_state} (attempted -> {to_state})"
            ),
        )


class GuardViolationError(InvalidTransitionError):
    """Raised when one or more transition guards fail."""

    def __init__(
        self,
        incident_id: str,
        from_state: IncidentState,
        to_state: IncidentState,
        failed_guards: tuple[str, ...],
    ) -> None:
        self.failed_guards = failed_guards
        super().__init__(
            incident_id=incident_id,
            from_state=from_state,
            to_state=to_state,
            message=(
                f"Guard violation for incident '{incident_id}' "
                f"({from_state} -> {to_state}): {', '.join(failed_guards)}"
            ),
        )


class IncidentEvent(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: str
    event_type: str
    incident_id: str
    from_state: IncidentState | None
    to_state: IncidentState
    actor: str
    occurred_at: datetime
    reason: str | None = None

    @field_validator("occurred_at")
    @classmethod
    def _validate_occurred_at(cls, value: datetime) -> datetime:
        return _require_tz_aware(value)


class IncidentDetected(IncidentEvent):
    event_type: Literal["IncidentDetected"] = "IncidentDetected"


class AlertCorrelated(IncidentEvent):
    event_type: Literal["AlertCorrelated"] = "AlertCorrelated"


class TriageStarted(IncidentEvent):
    event_type: Literal["TriageStarted"] = "TriageStarted"


class IncidentDiagnosed(IncidentEvent):
    event_type: Literal["IncidentDiagnosed"] = "IncidentDiagnosed"


class RemediationProposed(IncidentEvent):
    event_type: Literal["RemediationProposed"] = "RemediationProposed"


class ApprovalRequested(IncidentEvent):
    event_type: Literal["ApprovalRequested"] = "ApprovalRequested"


class RemediationStarted(IncidentEvent):
    event_type: Literal["RemediationStarted"] = "RemediationStarted"


class ApprovalRejectedToProposal(IncidentEvent):
    event_type: Literal["ApprovalRejectedToProposal"] = "ApprovalRejectedToProposal"


class ApprovalRejectedToDiagnosis(IncidentEvent):
    event_type: Literal["ApprovalRejectedToDiagnosis"] = "ApprovalRejectedToDiagnosis"


class EscalationReassigned(IncidentEvent):
    event_type: Literal["EscalationReassigned"] = "EscalationReassigned"


class IncidentResolved(IncidentEvent):
    event_type: Literal["IncidentResolved"] = "IncidentResolved"


class IncidentEscalated(IncidentEvent):
    event_type: Literal["IncidentEscalated"] = "IncidentEscalated"


class IncidentAbandoned(IncidentEvent):
    event_type: Literal["IncidentAbandoned"] = "IncidentAbandoned"


def _is_stale_lease(incident: Incident, ctx: TransitionContext) -> bool:
    if incident.owner_lease is None or ctx.owner_lease is None:
        return False
    if ctx.owner_lease.fence < incident.owner_lease.fence:
        return True
    if ctx.owner_lease.fence == incident.owner_lease.fence:
        if ctx.owner_lease.token != incident.owner_lease.token:
            return True
        if ctx.owner_lease.expires_at.astimezone(
            UTC
        ) < incident.owner_lease.expires_at.astimezone(UTC):
            return True
    return False


def _effective_lease(incident: Incident, ctx: TransitionContext) -> OwnerLease | None:
    if ctx.owner_lease is None:
        return incident.owner_lease
    if _is_stale_lease(incident, ctx):
        return incident.owner_lease
    return ctx.owner_lease


def _effective_evidence(
    incident: Incident, ctx: TransitionContext
) -> tuple[EvidenceRef, ...]:
    return incident.evidence_refs + ctx.evidence_refs


def _effective_plan(
    incident: Incident, ctx: TransitionContext
) -> RemediationPlan | None:
    return (
        ctx.remediation_plan
        if ctx.remediation_plan is not None
        else incident.remediation_plan
    )


@dataclass(frozen=True, slots=True)
class GuardSpec:
    name: str
    check: Callable[[Incident, TransitionContext], str | None]


def _check_valid_lease(incident: Incident, ctx: TransitionContext) -> str | None:
    if _is_stale_lease(incident, ctx):
        return "stale owner lease fence cannot override newer lease"
    lease = _effective_lease(incident, ctx)
    if lease is None or not lease.is_valid_at(ctx.now):
        return "valid non-expired owner lease required"
    return None


def _check_evidence(incident: Incident, ctx: TransitionContext) -> str | None:
    if not _effective_evidence(incident, ctx):
        return "at least one evidence reference required"
    return None


def _check_remediation_plan(incident: Incident, ctx: TransitionContext) -> str | None:
    if _effective_plan(incident, ctx) is None:
        return "remediation plan required"
    return None


def _check_approved_plan(incident: Incident, ctx: TransitionContext) -> str | None:
    if (
        incident.remediation_plan is not None
        and ctx.remediation_plan is not None
        and ctx.remediation_plan.plan_id != incident.remediation_plan.plan_id
    ):
        return "remediation plan_id must match pending plan awaiting approval"
    plan = _effective_plan(incident, ctx)
    if plan is None or not plan.is_approved:
        return "approved remediation plan required"
    return None


def _check_policy_passed(incident: Incident, ctx: TransitionContext) -> str | None:
    plan = _effective_plan(incident, ctx)
    if plan is None or not plan.policy_passed:
        return "policy check pass required"
    return None


def _check_reason(incident: Incident, ctx: TransitionContext) -> str | None:
    del incident
    if ctx.reason is None or not ctx.reason.strip():
        return "non-empty reason required"
    return None


GUARD_VALID_LEASE = GuardSpec("has_valid_lease", _check_valid_lease)
GUARD_EVIDENCE = GuardSpec("has_evidence", _check_evidence)
GUARD_REMEDIATION_PLAN = GuardSpec("has_remediation_plan", _check_remediation_plan)
GUARD_APPROVED_PLAN = GuardSpec("has_approved_plan", _check_approved_plan)
GUARD_POLICY_PASSED = GuardSpec("policy_passed", _check_policy_passed)
GUARD_REASON = GuardSpec("has_reason", _check_reason)


@dataclass(frozen=True, slots=True)
class TransitionSpec:
    from_state: IncidentState
    to_state: IncidentState
    event_type: type[IncidentEvent]
    guards: tuple[GuardSpec, ...]
    apply_updates: Callable[[Incident, TransitionContext], dict[str, Any]] | None = None


def _reject_to_proposal_updates(
    incident: Incident, ctx: TransitionContext
) -> dict[str, Any]:
    plan = _effective_plan(incident, ctx)
    if plan is None:
        return {}
    return {
        "remediation_plan": plan.model_copy(
            update={"approved_by": None, "approved_at": None}
        )
    }


def _reject_to_diagnosis_updates(
    incident: Incident, ctx: TransitionContext
) -> dict[str, Any]:
    del incident, ctx
    return {"remediation_plan": None}


def _reassign_escalation_updates(
    incident: Incident, ctx: TransitionContext
) -> dict[str, Any]:
    del incident, ctx
    return {"escalation_reason": None}


def _resolve_updates(incident: Incident, ctx: TransitionContext) -> dict[str, Any]:
    del incident
    return {"resolved_at": ctx.now}


def _escalate_updates(incident: Incident, ctx: TransitionContext) -> dict[str, Any]:
    del incident
    return {"escalation_reason": ctx.reason}


def _abandon_updates(incident: Incident, ctx: TransitionContext) -> dict[str, Any]:
    del incident
    return {"abandoned_at": ctx.now, "abandonment_reason": ctx.reason}


def _build_transitions() -> Mapping[
    tuple[IncidentState, IncidentState], TransitionSpec
]:
    specs: list[TransitionSpec] = [
        # Happy path
        TransitionSpec(
            IncidentState.DETECTED,
            IncidentState.TRIAGING,
            TriageStarted,
            (GUARD_VALID_LEASE,),
        ),
        TransitionSpec(
            IncidentState.TRIAGING,
            IncidentState.DIAGNOSED,
            IncidentDiagnosed,
            (GUARD_VALID_LEASE, GUARD_EVIDENCE),
        ),
        TransitionSpec(
            IncidentState.DIAGNOSED,
            IncidentState.REMEDIATION_PROPOSED,
            RemediationProposed,
            (GUARD_VALID_LEASE, GUARD_REMEDIATION_PLAN),
        ),
        TransitionSpec(
            IncidentState.REMEDIATION_PROPOSED,
            IncidentState.AWAITING_APPROVAL,
            ApprovalRequested,
            (GUARD_VALID_LEASE, GUARD_REMEDIATION_PLAN),
        ),
        TransitionSpec(
            IncidentState.AWAITING_APPROVAL,
            IncidentState.REMEDIATING,
            RemediationStarted,
            (GUARD_VALID_LEASE, GUARD_APPROVED_PLAN, GUARD_POLICY_PASSED),
        ),
        TransitionSpec(
            IncidentState.REMEDIATING,
            IncidentState.RESOLVED,
            IncidentResolved,
            (GUARD_VALID_LEASE,),
            apply_updates=_resolve_updates,
        ),
        # HITL rejection / rework loops
        TransitionSpec(
            IncidentState.AWAITING_APPROVAL,
            IncidentState.REMEDIATION_PROPOSED,
            ApprovalRejectedToProposal,
            (GUARD_REASON,),
            apply_updates=_reject_to_proposal_updates,
        ),
        TransitionSpec(
            IncidentState.AWAITING_APPROVAL,
            IncidentState.DIAGNOSED,
            ApprovalRejectedToDiagnosis,
            (GUARD_REASON,),
            apply_updates=_reject_to_diagnosis_updates,
        ),
        # Escalated recovery / completion
        TransitionSpec(
            IncidentState.ESCALATED,
            IncidentState.TRIAGING,
            EscalationReassigned,
            (GUARD_VALID_LEASE,),
            apply_updates=_reassign_escalation_updates,
        ),
        TransitionSpec(
            IncidentState.ESCALATED,
            IncidentState.RESOLVED,
            IncidentResolved,
            (GUARD_REASON,),
            apply_updates=_resolve_updates,
        ),
        TransitionSpec(
            IncidentState.ESCALATED,
            IncidentState.ABANDONED,
            IncidentAbandoned,
            (GUARD_REASON,),
            apply_updates=_abandon_updates,
        ),
    ]

    # Any active state can escalate or be abandoned
    for active_state in (
        IncidentState.DETECTED,
        IncidentState.TRIAGING,
        IncidentState.DIAGNOSED,
        IncidentState.REMEDIATION_PROPOSED,
        IncidentState.AWAITING_APPROVAL,
        IncidentState.REMEDIATING,
    ):
        specs.append(
            TransitionSpec(
                active_state,
                IncidentState.ESCALATED,
                IncidentEscalated,
                (GUARD_REASON,),
                apply_updates=_escalate_updates,
            )
        )
        specs.append(
            TransitionSpec(
                active_state,
                IncidentState.ABANDONED,
                IncidentAbandoned,
                (GUARD_REASON,),
                apply_updates=_abandon_updates,
            )
        )

    table: dict[tuple[IncidentState, IncidentState], TransitionSpec] = {}
    for spec in specs:
        key = (spec.from_state, spec.to_state)
        if key in table:
            raise ValueError(f"Duplicate transition entry for {key}")
        table[key] = spec
    return MappingProxyType(table)


TRANSITIONS: Mapping[tuple[IncidentState, IncidentState], TransitionSpec] = (
    _build_transitions()
)


def transition(
    incident: Incident,
    to_state: IncidentState,
    ctx: TransitionContext,
) -> tuple[Incident, IncidentEvent]:
    """Apply a guarded state transition, returning a new Incident and exactly one event."""
    if incident.state in TERMINAL_STATES:
        raise TerminalStateError(incident.id, incident.state, to_state)

    spec = TRANSITIONS.get((incident.state, to_state))
    if spec is None:
        raise InvalidTransitionError(incident.id, incident.state, to_state)

    failed = tuple(
        guard.name for guard in spec.guards if guard.check(incident, ctx) is not None
    )
    if failed:
        raise GuardViolationError(incident.id, incident.state, to_state, failed)

    next_lease = (
        _effective_lease(incident, ctx)
        if GUARD_VALID_LEASE in spec.guards
        else incident.owner_lease
    )
    updates: dict[str, Any] = {
        "state": to_state,
        "updated_at": ctx.now,
        "owner_lease": next_lease,
        "evidence_refs": _effective_evidence(incident, ctx),
        "remediation_plan": _effective_plan(incident, ctx),
    }
    if spec.apply_updates is not None:
        updates.update(spec.apply_updates(incident, ctx))

    next_incident = incident.model_copy(update=updates)
    event = spec.event_type(
        event_id=str(uuid4()),
        event_type=spec.event_type.__name__,
        incident_id=incident.id,
        from_state=incident.state,
        to_state=to_state,
        actor=ctx.actor,
        occurred_at=ctx.now,
        reason=ctx.reason,
    )
    return next_incident, event


def compute_fingerprint(alert: SourceAlert) -> str:
    """Compute a deterministic SHA-256 fingerprint from alertname, namespace, and service."""
    canonical = json.dumps(
        [
            alert.alertname.strip().lower(),
            alert.namespace.strip().lower(),
            alert.service.strip().lower(),
        ],
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def correlate_alert(
    alert: SourceAlert,
    existing_incidents: Sequence[Incident],
    window: timedelta,
    now: datetime,
    *,
    severity: Severity = Severity.SEV3,
    actor: str = "alert-ingestor",
) -> tuple[Incident, IncidentEvent, bool]:
    """Correlate an incoming alert into an active matching incident or open a new one."""
    _require_tz_aware(now)
    if window < timedelta(0):
        raise ValueError("deduplication window must be non-negative")

    now_utc = now.astimezone(UTC)
    fingerprint = compute_fingerprint(alert)
    matches = [
        inc
        for inc in existing_incidents
        if inc.fingerprint == fingerprint
        and inc.state not in TERMINAL_STATES
        and timedelta(0) <= (now_utc - inc.last_seen_at.astimezone(UTC)) <= window
    ]

    if matches:
        target = max(matches, key=lambda inc: inc.last_seen_at.astimezone(UTC))
        latest_seen = (
            now
            if now_utc >= target.last_seen_at.astimezone(UTC)
            else target.last_seen_at
        )
        updated = target.model_copy(
            update={
                "source_alerts": target.source_alerts + (alert,),
                "updated_at": now,
                "last_seen_at": latest_seen,
            }
        )
        event: IncidentEvent = AlertCorrelated(
            event_id=str(uuid4()),
            incident_id=target.id,
            from_state=target.state,
            to_state=target.state,
            actor=actor,
            occurred_at=now,
        )
        return updated, event, False

    incident_id = str(uuid4())
    created = Incident(
        id=incident_id,
        fingerprint=fingerprint,
        severity=severity,
        state=IncidentState.DETECTED,
        source_alerts=(alert,),
        created_at=now,
        updated_at=now,
        last_seen_at=now,
    )
    detected_event: IncidentEvent = IncidentDetected(
        event_id=str(uuid4()),
        incident_id=incident_id,
        from_state=None,
        to_state=IncidentState.DETECTED,
        actor=actor,
        occurred_at=now,
    )
    return created, detected_event, True
