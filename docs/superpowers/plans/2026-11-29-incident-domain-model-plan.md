# Incident Aggregate & Lifecycle State Machine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the pure, zero-IO `libs/domain` workspace package defining the immutable `Incident` aggregate, declarative finite state machine (`TRANSITIONS`), transition guards, typed errors, domain events, alert fingerprinting/correlation, Hypothesis 10k-attempt property tests, and a code-generated Mermaid lifecycle diagram enforced in CI.

**Architecture:** `libs/domain` sits at the bottom of the workspace dependency DAG with only `pydantic>=2.0.0` at runtime. One immutable `TRANSITIONS: Mapping[tuple[IncidentState, IncidentState], TransitionSpec]` table drives both `transition(incident, to_state, ctx) -> tuple[Incident, IncidentEvent]` and `domain.diagram.render_mermaid()`, making documentation drift impossible and keeping `docs/incident-lifecycle.md` verified in CI.

**Tech Stack:** Python 3.12+, `uv`, Pydantic v2 (`frozen=True`, `extra="forbid"`), Hypothesis (`>=6.100.0`), pytest, pytest-cov, ruff, mypy (`--strict`), GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-11-29-incident-domain-model-design.md`

## Global Constraints

- Runtime dependencies of `libs/domain` MUST be `pydantic>=2.0.0` ONLY — zero IO, zero dependency on `ports`, `config`, `db`, or `adapters`.
- All domain models MUST be frozen Pydantic v2 models (`ConfigDict(frozen=True, extra="forbid")`), use `tuple` for list-like fields, and reject naive (non-timezone-aware) datetimes.
- `TERMINAL_STATES = frozenset({IncidentState.RESOLVED, IncidentState.ABANDONED})` MUST have zero outgoing transitions; any transition attempt from `RESOLVED` or `ABANDONED` MUST raise `TerminalStateError`. `ESCALATED` is non-terminal.
- Every entry in `TRANSITIONS` MUST map to exactly one concrete `IncidentEvent` subclass.
- `domain/__init__.py` MUST NOT import `domain.diagram`, so `python -m domain.diagram` emits zero `runpy` warnings.
- All Python files in `libs/domain` MUST pass `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy . --strict`, and `uv run pytest --cov=. --cov-fail-under=80`.
- `uv run scripts/security-audit.py` MUST pass with 0 unsuppressed vulnerabilities after adding `hypothesis` to `uv.lock`.
- Branch: `feature/incident-domain-model` (already checked out off `origin/main`). Never stage untracked `patch.py` or `patch_dockerfile.py`.

---

## File Map

| Path | Action | Responsibility |
| :--- | :--- | :--- |
| `libs/domain/pyproject.toml` | Create | Workspace package `domain` (`pydantic>=2.0.0` runtime; `hypothesis`, `pytest`, `pytest-cov`, `ruff`, `mypy` dev) |
| `libs/domain/README.md` | Create | Package readme referenced by `pyproject.toml` |
| `libs/domain/domain/py.typed` | Create | PEP 561 typed package marker |
| `libs/domain/domain/__init__.py` | Create | Public re-exports from `domain.incident` (excluding `domain.diagram`) |
| `libs/domain/domain/incident.py` | Create | `Incident`, enums, value objects, `TRANSITIONS`, guards, `transition()`, typed errors, events, `compute_fingerprint()`, `correlate_alert()` |
| `libs/domain/tests/test_incident.py` | Create | Unit tests for models, every transition, guards, terminal states, events, 5x fingerprinting & correlation |
| `libs/domain/tests/test_state_machine_properties.py` | Create | Hypothesis random walk (>= 10,000 transition attempts) + fingerprinting/correlation properties |
| `libs/domain/domain/diagram.py` | Create | `render_mermaid()` + CLI (`python -m domain.diagram`) reading `TRANSITIONS` directly |
| `libs/domain/tests/test_diagram.py` | Create | Diagram completeness & zero-drift assertion against `docs/incident-lifecycle.md` |
| `docs/incident-lifecycle.md` | Create | Auto-generated Mermaid `stateDiagram-v2` + transition reference table |
| `Makefile` | Modify | Add `incident-diagram` target |
| `.github/workflows/ci.yml` | Modify | Add `libs_domain` to `detect-changes` and diagram drift check step |
| `uv.lock` | Modify | Updated workspace lockfile including `domain` and `hypothesis` |

---

### Task 1: `libs/domain` Package, `Incident` Aggregate, State Machine & Alert Fingerprinting

**Files:**
- Create: `libs/domain/pyproject.toml`
- Create: `libs/domain/README.md`
- Create: `libs/domain/domain/py.typed`
- Create: `libs/domain/domain/__init__.py`
- Create: `libs/domain/domain/incident.py`
- Create: `libs/domain/tests/test_incident.py`
- Modify: `uv.lock`

**Interfaces:**
- Consumes: `pydantic>=2.0.0` only.
- Produces:
  - Enums & constants: `IncidentState`, `TERMINAL_STATES`, `ACTIVE_STATES`, `Severity`
  - Value objects: `SourceAlert`, `EvidenceRef`, `OwnerLease`, `RemediationPlan`, `TransitionContext`
  - Aggregate: `Incident`
  - State machine: `GuardSpec`, `TransitionSpec`, `TRANSITIONS: Mapping[tuple[IncidentState, IncidentState], TransitionSpec]`, `transition(incident: Incident, to_state: IncidentState, ctx: TransitionContext) -> tuple[Incident, IncidentEvent]`
  - Errors: `IncidentDomainError`, `InvalidTransitionError`, `TerminalStateError`, `GuardViolationError`
  - Events: `IncidentEvent`, `IncidentDetected`, `AlertCorrelated`, `TriageStarted`, `IncidentDiagnosed`, `RemediationProposed`, `ApprovalRequested`, `RemediationStarted`, `ApprovalRejectedToProposal`, `ApprovalRejectedToDiagnosis`, `EscalationReassigned`, `IncidentResolved`, `IncidentEscalated`, `IncidentAbandoned`
  - Fingerprinting: `compute_fingerprint(alert: SourceAlert) -> str`, `correlate_alert(alert: SourceAlert, existing_incidents: Sequence[Incident], window: timedelta, now: datetime, *, severity: Severity = Severity.SEV3, actor: str = "alert-ingestor") -> tuple[Incident, IncidentEvent, bool]`

- [ ] **Step 1: Scaffold `libs/domain` metadata files**

Create `libs/domain/README.md`:
```markdown
# domain

Pure domain models, Incident aggregate, lifecycle state machine, and alert fingerprinting for the Incident Response Mesh.
```

Create `libs/domain/pyproject.toml`:
```toml
[project]
name = "domain"
version = "0.1.0"
description = "Pure Incident aggregate and lifecycle state machine for Incident Response Mesh"
readme = "README.md"
requires-python = ">=3.12"
dependencies = [
    "pydantic>=2.0.0",
]

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[dependency-groups]
dev = [
    "hypothesis>=6.100.0",
    "mypy>=2.3.1",
    "pytest>=9.1.1",
    "pytest-cov>=4.1.0",
    "ruff>=0.16.5",
]
```

Create empty `libs/domain/domain/py.typed` and `libs/domain/domain/__init__.py`.

- [ ] **Step 2: Write failing unit tests in `libs/domain/tests/test_incident.py`**

Create `libs/domain/tests/test_incident.py`:

```python
from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from domain.incident import (
    TERMINAL_STATES,
    TRANSITIONS,
    AlertCorrelated,
    ApprovalRejectedToDiagnosis,
    ApprovalRejectedToProposal,
    ApprovalRequested,
    EscalationReassigned,
    EvidenceRef,
    GuardViolationError,
    Incident,
    IncidentAbandoned,
    IncidentDetected,
    IncidentDiagnosed,
    IncidentEscalated,
    IncidentResolved,
    IncidentState,
    InvalidTransitionError,
    OwnerLease,
    RemediationPlan,
    RemediationProposed,
    RemediationStarted,
    Severity,
    SourceAlert,
    TerminalStateError,
    TransitionContext,
    TriageStarted,
    compute_fingerprint,
    correlate_alert,
    transition,
)

T0 = datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)


def _alert(
    alertname: str = "HighErrorRate",
    namespace: str = "victim",
    service: str = "checkout",
    fired_at: datetime = T0,
) -> SourceAlert:
    return SourceAlert(
        alertname=alertname,
        namespace=namespace,
        service=service,
        fired_at=fired_at,
        labels={"env": "prod"},
    )


def _lease(now: datetime = T0, ttl_seconds: int = 300) -> OwnerLease:
    return OwnerLease(
        owner_id="worker-1",
        token="lease-tok-1",
        fence=1,
        expires_at=now + timedelta(seconds=ttl_seconds),
    )


def _evidence(now: datetime = T0) -> EvidenceRef:
    return EvidenceRef(
        ref_id="ev-1",
        kind="logs",
        uri="blob://ev-1",
        summary="5xx spike in checkout",
        collected_at=now,
    )


def _plan(
    *,
    approved: bool = False,
    policy_passed: bool = False,
    now: datetime = T0,
) -> RemediationPlan:
    return RemediationPlan(
        plan_id="plan-1",
        summary="Rollback checkout deployment",
        actions=("kubectl rollout undo deploy/checkout -n victim",),
        approved_by="oncall-alice" if approved else None,
        approved_at=now if approved else None,
        policy_passed=policy_passed,
    )


def _new_incident(now: datetime = T0) -> Incident:
    inc, _, _ = correlate_alert(
        _alert(fired_at=now),
        existing_incidents=(),
        window=timedelta(minutes=5),
        now=now,
        severity=Severity.SEV1,
    )
    return inc


def test_naive_datetime_rejected() -> None:
    naive = datetime(2026, 11, 29, 10, 0, 0)
    with pytest.raises(ValidationError, match="timezone-aware"):
        SourceAlert(
            alertname="HighLatency",
            namespace="victim",
            service="cart",
            fired_at=naive,
        )


def test_remediation_plan_approval_pair_validated() -> None:
    with pytest.raises(ValidationError, match="approved_by and approved_at"):
        RemediationPlan(
            plan_id="p-1",
            summary="Restart pod",
            actions=("kubectl delete pod x",),
            approved_by="alice",
            approved_at=None,
        )


def test_incident_is_immutable_on_transition() -> None:
    inc = _new_incident()
    ctx = TransitionContext(now=T0 + timedelta(seconds=10), actor="triage-agent", owner_lease=_lease())
    next_inc, event = transition(inc, IncidentState.TRIAGING, ctx)

    assert inc.state is IncidentState.DETECTED
    assert inc.owner_lease is None
    assert next_inc.state is IncidentState.TRIAGING
    assert isinstance(event, TriageStarted)
    with pytest.raises(ValidationError):
        next_inc.state = IncidentState.RESOLVED  # type: ignore[misc]


def test_full_happy_path_lifecycle() -> None:
    inc, ev0, is_new = correlate_alert(
        _alert(),
        existing_incidents=(),
        window=timedelta(minutes=5),
        now=T0,
        severity=Severity.SEV1,
    )
    assert is_new is True
    assert isinstance(ev0, IncidentDetected)
    assert inc.state is IncidentState.DETECTED

    t1 = T0 + timedelta(seconds=5)
    inc, ev1 = transition(
        inc,
        IncidentState.TRIAGING,
        TransitionContext(now=t1, actor="triage", owner_lease=_lease(t1)),
    )
    assert isinstance(ev1, TriageStarted)
    assert inc.state is IncidentState.TRIAGING

    t2 = T0 + timedelta(seconds=10)
    inc, ev2 = transition(
        inc,
        IncidentState.DIAGNOSED,
        TransitionContext(now=t2, actor="diag", evidence_refs=(_evidence(t2),)),
    )
    assert isinstance(ev2, IncidentDiagnosed)
    assert inc.state is IncidentState.DIAGNOSED
    assert len(inc.evidence_refs) == 1

    t3 = T0 + timedelta(seconds=15)
    inc, ev3 = transition(
        inc,
        IncidentState.REMEDIATION_PROPOSED,
        TransitionContext(now=t3, actor="planner", remediation_plan=_plan(now=t3)),
    )
    assert isinstance(ev3, RemediationProposed)
    assert inc.state is IncidentState.REMEDIATION_PROPOSED

    t4 = T0 + timedelta(seconds=20)
    inc, ev4 = transition(
        inc,
        IncidentState.AWAITING_APPROVAL,
        TransitionContext(now=t4, actor="planner"),
    )
    assert isinstance(ev4, ApprovalRequested)
    assert inc.state is IncidentState.AWAITING_APPROVAL

    t5 = T0 + timedelta(seconds=25)
    inc, ev5 = transition(
        inc,
        IncidentState.REMEDIATING,
        TransitionContext(
            now=t5,
            actor="executor",
            remediation_plan=_plan(approved=True, policy_passed=True, now=t5),
        ),
    )
    assert isinstance(ev5, RemediationStarted)
    assert inc.state is IncidentState.REMEDIATING

    t6 = T0 + timedelta(seconds=30)
    inc, ev6 = transition(
        inc,
        IncidentState.RESOLVED,
        TransitionContext(now=t6, actor="executor"),
    )
    assert isinstance(ev6, IncidentResolved)
    assert inc.state is IncidentState.RESOLVED
    assert inc.resolved_at == t6


def test_remediating_guards_require_lease_approval_and_policy() -> None:
    inc = _new_incident()
    inc, _ = transition(
        inc,
        IncidentState.TRIAGING,
        TransitionContext(now=T0, actor="a", owner_lease=_lease(T0, ttl_seconds=60)),
    )
    inc, _ = transition(
        inc,
        IncidentState.DIAGNOSED,
        TransitionContext(now=T0, actor="a", evidence_refs=(_evidence(T0),)),
    )
    inc, _ = transition(
        inc,
        IncidentState.REMEDIATION_PROPOSED,
        TransitionContext(now=T0, actor="a", remediation_plan=_plan(now=T0)),
    )
    inc, _ = transition(
        inc,
        IncidentState.AWAITING_APPROVAL,
        TransitionContext(now=T0, actor="a"),
    )

    # Expired lease + unapproved plan + policy not passed -> all 3 guards reported
    expired_time = T0 + timedelta(seconds=120)
    with pytest.raises(GuardViolationError) as exc_info:
        transition(
            inc,
            IncidentState.REMEDIATING,
            TransitionContext(now=expired_time, actor="executor"),
        )
    assert set(exc_info.value.failed_guards) == {
        "has_valid_lease",
        "has_approved_plan",
        "policy_passed",
    }

    # Approved plan but policy_passed=False -> fails policy_passed only
    with pytest.raises(GuardViolationError) as exc_info2:
        transition(
            inc,
            IncidentState.REMEDIATING,
            TransitionContext(
                now=T0 + timedelta(seconds=10),
                actor="executor",
                remediation_plan=_plan(approved=True, policy_passed=False, now=T0),
            ),
        )
    assert exc_info2.value.failed_guards == ("policy_passed",)


def test_awaiting_approval_rejection_loops() -> None:
    inc = _new_incident()
    inc, _ = transition(
        inc,
        IncidentState.TRIAGING,
        TransitionContext(now=T0, actor="a", owner_lease=_lease(T0)),
    )
    inc, _ = transition(
        inc,
        IncidentState.DIAGNOSED,
        TransitionContext(now=T0, actor="a", evidence_refs=(_evidence(T0),)),
    )
    inc, _ = transition(
        inc,
        IncidentState.REMEDIATION_PROPOSED,
        TransitionContext(
            now=T0,
            actor="a",
            remediation_plan=_plan(approved=True, policy_passed=True, now=T0),
        ),
    )
    awaiting, _ = transition(
        inc,
        IncidentState.AWAITING_APPROVAL,
        TransitionContext(now=T0, actor="a"),
    )

    # Reject back to proposal clears approval metadata
    reproposed, ev_prop = transition(
        awaiting,
        IncidentState.REMEDIATION_PROPOSED,
        TransitionContext(now=T0 + timedelta(seconds=5), actor="human", reason="Wrong rollout revision"),
    )
    assert isinstance(ev_prop, ApprovalRejectedToProposal)
    assert reproposed.remediation_plan is not None
    assert reproposed.remediation_plan.is_approved is False
    assert reproposed.remediation_plan.approved_by is None

    # Reject back to diagnosis clears remediation_plan completely
    rediag, ev_diag = transition(
        awaiting,
        IncidentState.DIAGNOSED,
        TransitionContext(now=T0 + timedelta(seconds=5), actor="human", reason="Root cause incomplete"),
    )
    assert isinstance(ev_diag, ApprovalRejectedToDiagnosis)
    assert rediag.remediation_plan is None


def test_escalated_is_non_terminal_and_can_reassign_resolve_or_abandon() -> None:
    inc = _new_incident()
    esc, ev_esc = transition(
        inc,
        IncidentState.ESCALATED,
        TransitionContext(now=T0, actor="triage", reason="Needs human SME"),
    )
    assert isinstance(ev_esc, IncidentEscalated)
    assert esc.escalation_reason == "Needs human SME"

    # Reassign back to TRIAGING clears escalation_reason
    reassigned, ev_re = transition(
        esc,
        IncidentState.TRIAGING,
        TransitionContext(now=T0 + timedelta(seconds=10), actor="sme", owner_lease=_lease(T0)),
    )
    assert isinstance(ev_re, EscalationReassigned)
    assert reassigned.state is IncidentState.TRIAGING
    assert reassigned.escalation_reason is None

    # Resolve directly from ESCALATED
    resolved, ev_res = transition(
        esc,
        IncidentState.RESOLVED,
        TransitionContext(now=T0 + timedelta(seconds=10), actor="sme", reason="Mitigated manually"),
    )
    assert isinstance(ev_res, IncidentResolved)
    assert resolved.resolved_at == T0 + timedelta(seconds=10)

    # Abandon directly from ESCALATED
    abandoned, ev_ab = transition(
        esc,
        IncidentState.ABANDONED,
        TransitionContext(now=T0 + timedelta(seconds=10), actor="sme", reason="Duplicate noise"),
    )
    assert isinstance(ev_ab, IncidentAbandoned)
    assert abandoned.abandoned_at == T0 + timedelta(seconds=10)
    assert abandoned.abandonment_reason == "Duplicate noise"


@pytest.mark.parametrize("terminal_state", sorted(TERMINAL_STATES, key=str))
@pytest.mark.parametrize("target_state", list(IncidentState))
def test_terminal_states_are_immutable(
    terminal_state: IncidentState, target_state: IncidentState
) -> None:
    base = _new_incident()
    terminal_inc = base.model_copy(
        update={
            "state": terminal_state,
            "owner_lease": _lease(T0),
            "evidence_refs": (_evidence(T0),),
            "remediation_plan": _plan(approved=True, policy_passed=True, now=T0),
        }
    )
    ctx = TransitionContext(
        now=T0 + timedelta(seconds=1),
        actor="any-actor",
        reason="trying to escape terminal state",
        owner_lease=_lease(T0),
        evidence_refs=(_evidence(T0),),
        remediation_plan=_plan(approved=True, policy_passed=True, now=T0),
    )
    with pytest.raises(TerminalStateError):
        transition(terminal_inc, target_state, ctx)


def test_every_transition_in_table_emits_exact_single_event_type() -> None:
    base = _new_incident()
    full_ctx = TransitionContext(
        now=T0 + timedelta(seconds=5),
        actor="tester",
        reason="valid reason",
        owner_lease=_lease(T0),
        evidence_refs=(_evidence(T0),),
        remediation_plan=_plan(approved=True, policy_passed=True, now=T0),
    )

    for (from_state, to_state), spec in TRANSITIONS.items():
        assert from_state not in TERMINAL_STATES
        seeded = base.model_copy(
            update={
                "state": from_state,
                "owner_lease": _lease(T0),
                "evidence_refs": (_evidence(T0),),
                "remediation_plan": _plan(approved=True, policy_passed=True, now=T0),
            }
        )
        updated, event = transition(seeded, to_state, full_ctx)
        assert updated.state is to_state
        assert type(event) is spec.event_type
        assert event.event_type == spec.event_type.__name__
        assert event.from_state is from_state
        assert event.to_state is to_state


def test_illegal_transition_raises_typed_error() -> None:
    inc = _new_incident()
    with pytest.raises(InvalidTransitionError) as exc_info:
        transition(
            inc,
            IncidentState.REMEDIATING,
            TransitionContext(now=T0, actor="rogue", owner_lease=_lease(T0)),
        )
    assert exc_info.value.from_state is IncidentState.DETECTED
    assert exc_info.value.to_state is IncidentState.REMEDIATING


def test_fingerprinting_five_identical_alerts_within_window_map_to_one_incident() -> None:
    window = timedelta(minutes=10)
    incidents: list[Incident] = []

    for i in range(5):
        t = T0 + timedelta(minutes=i)
        alert = _alert(
            alertname="  HighErrorRate " if i % 2 else "higherrorrate",
            namespace="Victim",
            service="checkout",
            fired_at=t,
        )
        inc, event, is_new = correlate_alert(
            alert,
            existing_incidents=incidents,
            window=window,
            now=t,
            severity=Severity.SEV2,
        )
        if is_new:
            assert i == 0
            assert isinstance(event, IncidentDetected)
            incidents.append(inc)
        else:
            assert i > 0
            assert isinstance(event, AlertCorrelated)
            incidents = [inc if x.id == inc.id else x for x in incidents]

    assert len(incidents) == 1
    assert len(incidents[0].source_alerts) == 5
    assert incidents[0].last_seen_at == T0 + timedelta(minutes=4)


def test_fingerprinting_creates_new_incident_after_window_or_terminal_or_different_key() -> None:
    window = timedelta(minutes=5)
    inc1, _, is_new1 = correlate_alert(_alert(), (), window, now=T0)
    assert is_new1 is True

    # Different service -> different fingerprint -> new incident
    inc_other, _, is_new_other = correlate_alert(
        _alert(service="payments"), (inc1,), window, now=T0 + timedelta(minutes=1)
    )
    assert is_new_other is True
    assert inc_other.fingerprint != inc1.fingerprint
    assert compute_fingerprint(_alert()) != compute_fingerprint(_alert(service="payments"))

    # After deduplication window expires -> new incident
    inc_expired, _, is_new_expired = correlate_alert(
        _alert(fired_at=T0 + timedelta(minutes=6)),
        (inc1,),
        window,
        now=T0 + timedelta(minutes=6),
    )
    assert is_new_expired is True
    assert inc_expired.id != inc1.id

    # Terminal incident with same fingerprint within window -> new incident
    abandoned, _ = transition(
        inc1,
        IncidentState.ABANDONED,
        TransitionContext(now=T0 + timedelta(minutes=1), actor="op", reason="false alarm"),
    )
    inc_after_term, _, is_new_term = correlate_alert(
        _alert(fired_at=T0 + timedelta(minutes=2)),
        (abandoned,),
        window,
        now=T0 + timedelta(minutes=2),
    )
    assert is_new_term is True
    assert inc_after_term.id != abandoned.id
```

- [ ] **Step 3: Lock dependencies and run tests to verify RED**

Run:
```bash
uv lock && (cd libs/domain && uv sync --all-extras && uv run pytest tests/test_incident.py -v)
```
Expected: FAIL with `ModuleNotFoundError: No module named 'domain.incident'`.

- [ ] **Step 4: Implement `libs/domain/domain/incident.py` and `libs/domain/domain/__init__.py`**

Create `libs/domain/domain/incident.py`:

```python
from __future__ import annotations

import hashlib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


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
    labels: dict[str, str] = Field(default_factory=dict)
    annotations: dict[str, str] = Field(default_factory=dict)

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
        return self.expires_at > now and self.fence >= 1 and bool(self.token.strip())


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


def _effective_lease(incident: Incident, ctx: TransitionContext) -> OwnerLease | None:
    return ctx.owner_lease if ctx.owner_lease is not None else incident.owner_lease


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


def _build_transitions() -> Mapping[tuple[IncidentState, IncidentState], TransitionSpec]:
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

    updates: dict[str, Any] = {
        "state": to_state,
        "updated_at": ctx.now,
        "owner_lease": _effective_lease(incident, ctx),
        "evidence_refs": _effective_evidence(incident, ctx),
        "remediation_plan": _effective_plan(incident, ctx),
    }
    if spec.apply_updates is not None:
        updates.update(spec.apply_updates(incident, ctx))

    next_incident = incident.model_copy(update=updates)
    event = spec.event_type(
        event_id=str(uuid4()),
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

    fingerprint = compute_fingerprint(alert)
    matches = [
        inc
        for inc in existing_incidents
        if inc.fingerprint == fingerprint
        and inc.state not in TERMINAL_STATES
        and timedelta(0) <= (now - inc.last_seen_at) <= window
    ]

    if matches:
        target = max(matches, key=lambda inc: inc.last_seen_at)
        updated = target.model_copy(
            update={
                "source_alerts": target.source_alerts + (alert,),
                "updated_at": now,
                "last_seen_at": max(target.last_seen_at, now),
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
```

Update `libs/domain/domain/__init__.py` (re-exporting public `domain.incident` symbols only — never `domain.diagram`):
```python
from domain.incident import (
    ACTIVE_STATES,
    TERMINAL_STATES,
    TRANSITIONS,
    AlertCorrelated,
    ApprovalRejectedToDiagnosis,
    ApprovalRejectedToProposal,
    ApprovalRequested,
    EscalationReassigned,
    EvidenceRef,
    GuardSpec,
    GuardViolationError,
    Incident,
    IncidentAbandoned,
    IncidentDetected,
    IncidentDiagnosed,
    IncidentDomainError,
    IncidentEscalated,
    IncidentEvent,
    IncidentResolved,
    IncidentState,
    InvalidTransitionError,
    OwnerLease,
    RemediationPlan,
    RemediationProposed,
    RemediationStarted,
    Severity,
    SourceAlert,
    TerminalStateError,
    TransitionContext,
    TransitionSpec,
    TriageStarted,
    compute_fingerprint,
    correlate_alert,
    transition,
)

__all__ = [
    "ACTIVE_STATES",
    "TERMINAL_STATES",
    "TRANSITIONS",
    "AlertCorrelated",
    "ApprovalRejectedToDiagnosis",
    "ApprovalRejectedToProposal",
    "ApprovalRequested",
    "EscalationReassigned",
    "EvidenceRef",
    "GuardSpec",
    "GuardViolationError",
    "Incident",
    "IncidentAbandoned",
    "IncidentDetected",
    "IncidentDiagnosed",
    "IncidentDomainError",
    "IncidentEscalated",
    "IncidentEvent",
    "IncidentResolved",
    "IncidentState",
    "InvalidTransitionError",
    "OwnerLease",
    "RemediationPlan",
    "RemediationProposed",
    "RemediationStarted",
    "Severity",
    "SourceAlert",
    "TerminalStateError",
    "TransitionContext",
    "TransitionSpec",
    "TriageStarted",
    "compute_fingerprint",
    "correlate_alert",
    "transition",
]
```

- [ ] **Step 5: Run ruff, mypy --strict, and pytest with coverage**

Run:
```bash
cd libs/domain && \
uv run ruff check . && \
uv run ruff format --check . && \
uv run mypy . --strict && \
uv run pytest --cov=. --cov-fail-under=80 -v
```
Expected:
- `ruff check`, `ruff format --check`, `mypy . --strict` pass with 0 issues.
- All unit tests pass with coverage >= 80%.

- [ ] **Step 6: Commit**

```bash
git add libs/domain uv.lock
git commit -m "feat(domain): add Incident aggregate, guarded state machine, events, and fingerprinting"
```

---

### Task 2: Hypothesis Property-Based State Machine Verification (10,000+ Attempts)

**Files:**
- Create: `libs/domain/tests/test_state_machine_properties.py`

**Interfaces:**
- Consumes: `domain.incident` (`Incident`, `IncidentState`, `TERMINAL_STATES`, `TRANSITIONS`, `TransitionContext`, `OwnerLease`, `EvidenceRef`, `RemediationPlan`, `SourceAlert`, `Severity`, `InvalidTransitionError`, `TerminalStateError`, `GuardViolationError`, `transition`, `compute_fingerprint`, `correlate_alert`).
- Produces: Property-based test suite executing >= 10,000 random transition attempts and alert correlation invariants.

- [ ] **Step 1: Write `libs/domain/tests/test_state_machine_properties.py`**

Create `libs/domain/tests/test_state_machine_properties.py`:

```python
from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from hypothesis import given, settings
from hypothesis import strategies as st

from domain.incident import (
    TERMINAL_STATES,
    TRANSITIONS,
    EvidenceRef,
    GuardViolationError,
    Incident,
    IncidentState,
    InvalidTransitionError,
    OwnerLease,
    RemediationPlan,
    Severity,
    SourceAlert,
    TerminalStateError,
    TransitionContext,
    compute_fingerprint,
    correlate_alert,
    transition,
)

BASE_TIME = datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)


@dataclass(frozen=True)
class _StepInput:
    target: IncidentState
    delta_seconds: int
    include_valid_lease: bool
    include_expired_lease: bool
    include_evidence: bool
    plan_mode: str  # "none" | "unapproved" | "approved_no_policy" | "approved_policy"
    reason: str | None


_step_strategy = st.builds(
    _StepInput,
    target=st.sampled_from(list(IncidentState)),
    delta_seconds=st.integers(min_value=1, max_value=120),
    include_valid_lease=st.booleans(),
    include_expired_lease=st.booleans(),
    include_evidence=st.booleans(),
    plan_mode=st.sampled_from(
        ["none", "unapproved", "approved_no_policy", "approved_policy"]
    ),
    reason=st.sampled_from([None, "", "   ", "operator action"]),
)


def _build_ctx(step: _StepInput, now: datetime) -> TransitionContext:
    lease: OwnerLease | None = None
    if step.include_valid_lease:
        lease = OwnerLease(
            owner_id="worker-prop",
            token="tok-prop",
            fence=1,
            expires_at=now + timedelta(seconds=300),
        )
    elif step.include_expired_lease:
        lease = OwnerLease(
            owner_id="worker-prop",
            token="tok-expired",
            fence=1,
            expires_at=now - timedelta(seconds=1),
        )

    evidence: tuple[EvidenceRef, ...] = (
        (
            EvidenceRef(
                ref_id="ev-prop",
                kind="logs",
                uri="blob://ev-prop",
                collected_at=now,
            ),
        )
        if step.include_evidence
        else ()
    )

    plan: RemediationPlan | None = None
    if step.plan_mode == "unapproved":
        plan = RemediationPlan(
            plan_id="plan-prop",
            summary="Restart pod",
            actions=("kubectl delete pod x",),
        )
    elif step.plan_mode == "approved_no_policy":
        plan = RemediationPlan(
            plan_id="plan-prop",
            summary="Restart pod",
            actions=("kubectl delete pod x",),
            approved_by="approver",
            approved_at=now,
            policy_passed=False,
        )
    elif step.plan_mode == "approved_policy":
        plan = RemediationPlan(
            plan_id="plan-prop",
            summary="Restart pod",
            actions=("kubectl delete pod x",),
            approved_by="approver",
            approved_at=now,
            policy_passed=True,
        )

    return TransitionContext(
        now=now,
        actor="hypothesis-runner",
        reason=step.reason,
        owner_lease=lease,
        evidence_refs=evidence,
        remediation_plan=plan,
    )


# 200 examples x 50 steps = 10,000 random transition attempts
@settings(max_examples=200, deadline=None)
@given(steps=st.lists(_step_strategy, min_size=50, max_size=50))
def test_random_walk_ten_thousand_attempts_never_reaches_invalid_state(
    steps: list[_StepInput],
) -> None:
    alert = SourceAlert(
        alertname="PropAlert",
        namespace="victim",
        service="api",
        fired_at=BASE_TIME,
    )
    current, _, _ = correlate_alert(
        alert,
        existing_incidents=(),
        window=timedelta(minutes=5),
        now=BASE_TIME,
        severity=Severity.SEV2,
    )
    now = BASE_TIME

    for step in steps:
        now = now + timedelta(seconds=step.delta_seconds)
        ctx = _build_ctx(step, now)
        prev_snapshot = current.model_dump()
        prev_state = current.state
        spec = TRANSITIONS.get((prev_state, step.target))

        if prev_state in TERMINAL_STATES:
            try:
                transition(current, step.target, ctx)
            except TerminalStateError:
                assert current.state is prev_state
                assert current.model_dump() == prev_snapshot
            else:
                raise AssertionError(
                    f"Terminal state {prev_state} allowed transition to {step.target}"
                )
            continue

        if spec is None:
            try:
                transition(current, step.target, ctx)
            except InvalidTransitionError as exc:
                assert not isinstance(exc, GuardViolationError)
                assert current.state is prev_state
                assert current.model_dump() == prev_snapshot
            else:
                raise AssertionError(
                    f"Illegal transition {prev_state} -> {step.target} succeeded"
                )
            continue

        expected_failed = tuple(
            g.name for g in spec.guards if g.check(current, ctx) is not None
        )
        if expected_failed:
            try:
                transition(current, step.target, ctx)
            except GuardViolationError as exc:
                assert exc.failed_guards == expected_failed
                assert current.state is prev_state
                assert current.model_dump() == prev_snapshot
            else:
                raise AssertionError(
                    f"Guarded transition {prev_state} -> {step.target} bypassed {expected_failed}"
                )
            continue

        next_inc, event = transition(current, step.target, ctx)
        # Original frozen aggregate untouched
        assert current.model_dump() == prev_snapshot
        # New aggregate is in a valid state matching target
        assert next_inc.state is step.target
        assert next_inc.state in IncidentState
        # Exactly one expected event emitted
        assert type(event) is spec.event_type
        assert event.from_state is prev_state
        assert event.to_state is step.target
        current = next_inc


_non_empty_label = st.text(
    alphabet=st.characters(
        codec="ascii",
        categories=("Ll", "Lu", "Nd"),
        include_characters="-_",
    ),
    min_size=1,
    max_size=20,
)


@settings(max_examples=100, deadline=None)
@given(
    alertname=_non_empty_label,
    namespace=_non_empty_label,
    service=_non_empty_label,
    count=st.integers(min_value=1, max_value=10),
)
def test_fingerprint_and_correlation_within_window_always_produce_single_incident(
    alertname: str, namespace: str, service: str, count: int
) -> None:
    window = timedelta(minutes=15)
    incidents: list[Incident] = []
    expected_fp = compute_fingerprint(
        SourceAlert(
            alertname=alertname,
            namespace=namespace,
            service=service,
            fired_at=BASE_TIME,
        )
    )

    for idx in range(count):
        now = BASE_TIME + timedelta(seconds=idx * 30)
        alert = SourceAlert(
            alertname=f" {alertname.upper()} ",
            namespace=namespace.lower(),
            service=service,
            fired_at=now,
        )
        assert compute_fingerprint(alert) == expected_fp
        inc, _, is_new = correlate_alert(alert, incidents, window, now=now)
        if is_new:
            incidents.append(inc)
        else:
            incidents = [inc if x.id == inc.id else x for x in incidents]

    assert len(incidents) == 1
    assert len(incidents[0].source_alerts) == count
```

- [ ] **Step 2: Run lint, format, mypy --strict, and pytest (confirming 10k attempts run fast and clean)**

Run:
```bash
cd libs/domain && \
uv run ruff check . && \
uv run ruff format --check . && \
uv run mypy . --strict && \
uv run pytest --cov=. --cov-fail-under=80 -v
```
Expected: All unit + Hypothesis property tests pass cleanly with coverage >= 80%.

- [ ] **Step 3: Commit**

```bash
git add libs/domain/tests/test_state_machine_properties.py
git commit -m "test(domain): add Hypothesis 10k-attempt state machine and correlation property tests"
```

---

### Task 3: Code-Generated Mermaid Diagram (`domain.diagram`), `Makefile` Target & `docs/incident-lifecycle.md`

**Files:**
- Create: `libs/domain/domain/diagram.py`
- Create: `libs/domain/tests/test_diagram.py`
- Create: `docs/incident-lifecycle.md`
- Modify: `Makefile:1-5`

**Interfaces:**
- Consumes: `domain.incident.IncidentState`, `domain.incident.TERMINAL_STATES`, `domain.incident.TRANSITIONS`.
- Produces: `domain.diagram.render_mermaid() -> str`, CLI `uv run python -m domain.diagram`, `Makefile` target `incident-diagram`, committed `docs/incident-lifecycle.md`.

- [ ] **Step 1: Write failing tests in `libs/domain/tests/test_diagram.py`**

Create `libs/domain/tests/test_diagram.py`:

```python
from __future__ import annotations

from pathlib import Path

from domain.diagram import render_mermaid
from domain.incident import TERMINAL_STATES, TRANSITIONS, IncidentState

_DOCS_FILE = Path(__file__).resolve().parents[3] / "docs" / "incident-lifecycle.md"


def test_render_mermaid_includes_every_state_and_transition() -> None:
    output = render_mermaid()
    assert "# Incident Lifecycle State Machine" in output
    assert "```mermaid" in output
    assert "stateDiagram-v2" in output
    assert "[*] --> DETECTED" in output

    for terminal in sorted(TERMINAL_STATES, key=str):
        assert f"{terminal} --> [*]" in output

    for state in IncidentState:
        assert str(state) in output

    for (from_state, to_state), spec in TRANSITIONS.items():
        edge_prefix = f"    {from_state} --> {to_state} : {spec.event_type.__name__}"
        assert edge_prefix in output


def test_committed_diagram_matches_generated_output() -> None:
    assert _DOCS_FILE.exists(), f"Missing generated doc: {_DOCS_FILE}"
    assert _DOCS_FILE.read_text(encoding="utf-8") == render_mermaid()
```

- [ ] **Step 2: Run test to verify RED**

Run:
```bash
cd libs/domain && uv run pytest tests/test_diagram.py -v
```
Expected: FAIL with `ModuleNotFoundError: No module named 'domain.diagram'`.

- [ ] **Step 3: Implement `libs/domain/domain/diagram.py` and add `incident-diagram` target to `Makefile`**

Create `libs/domain/domain/diagram.py`:

```python
from __future__ import annotations

from domain.incident import TERMINAL_STATES, TRANSITIONS, IncidentState, TransitionSpec

_STATE_ORDER: dict[IncidentState, int] = {
    state: idx for idx, state in enumerate(IncidentState)
}


def _sorted_transitions() -> list[TransitionSpec]:
    return sorted(
        TRANSITIONS.values(),
        key=lambda spec: (_STATE_ORDER[spec.from_state], _STATE_ORDER[spec.to_state]),
    )


def render_mermaid() -> str:
    """Render docs/incident-lifecycle.md directly from domain.incident.TRANSITIONS."""
    ordered = _sorted_transitions()
    lines: list[str] = [
        "# Incident Lifecycle State Machine",
        "",
        "Auto-generated by `make incident-diagram` from `libs/domain/domain/incident.py`. Do not edit by hand.",
        "",
        "```mermaid",
        "stateDiagram-v2",
        "    [*] --> DETECTED",
    ]

    for spec in ordered:
        guards = ", ".join(guard.name for guard in spec.guards)
        guard_suffix = f" [{guards}]" if guards else ""
        lines.append(
            f"    {spec.from_state} --> {spec.to_state} : "
            f"{spec.event_type.__name__}{guard_suffix}"
        )

    for terminal in sorted(TERMINAL_STATES, key=lambda s: _STATE_ORDER[s]):
        lines.append(f"    {terminal} --> [*]")

    lines.extend(
        [
            "```",
            "",
            "## Transition Reference",
            "",
            "| From | To | Event | Guards |",
            "|---|---|---|---|",
        ]
    )

    for spec in ordered:
        guards_md = ", ".join(f"`{guard.name}`" for guard in spec.guards) or "-"
        lines.append(
            f"| `{spec.from_state}` | `{spec.to_state}` | "
            f"`{spec.event_type.__name__}` | {guards_md} |"
        )

    lines.append("")
    return "\n".join(lines)


def main() -> None:
    print(render_mermaid(), end="")


if __name__ == "__main__":
    main()
```

Add `incident-diagram` to `Makefile` immediately after `config-docs` (lines 1-4):
```makefile
.PHONY: incident-diagram
incident-diagram:
	cd libs/domain && uv run python -m domain.diagram > ../../docs/incident-lifecycle.md
```

- [ ] **Step 4: Generate `docs/incident-lifecycle.md`, check zero `runpy` warnings, lint, typecheck, and run tests**

Run:
```bash
make incident-diagram && \
(cd libs/domain && uv run python -W error -m domain.diagram > /dev/null) && \
(cd libs/domain && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80 -v)
```
Expected:
- `make incident-diagram` writes `docs/incident-lifecycle.md`.
- `python -W error -m domain.diagram` exits `0` with zero warnings.
- `ruff`, `mypy --strict`, and all tests (including `test_diagram.py`) pass with coverage >= 80%.

- [ ] **Step 5: Commit**

```bash
git add libs/domain/domain/diagram.py libs/domain/tests/test_diagram.py docs/incident-lifecycle.md Makefile
git commit -m "feat(domain): generate incident lifecycle Mermaid diagram from TRANSITIONS"
```

---

### Task 4: CI Integration & Diagram Drift Check (`.github/workflows/ci.yml`)

**Files:**
- Modify: `.github/workflows/ci.yml:35-143`

**Interfaces:**
- Consumes: `libs/domain` package (Tasks 1–3), `docs/incident-lifecycle.md` (Task 3).
- Produces: CI matrix testing for `libs_domain` + deterministic CI diagram drift check (`git diff --exit-code ../../docs/incident-lifecycle.md`).

- [ ] **Step 1: Add `libs_domain` filter and diagram drift check step to `.github/workflows/ci.yml`**

In `.github/workflows/ci.yml`, under `detect-changes` → `filters:` (immediately after `libs_db:`):
```yaml
            libs_domain:
              - 'libs/domain/**'
              - 'docs/incident-lifecycle.md'
              - 'pyproject.toml'
              - 'uv.lock'
```

In `.github/workflows/ci.yml`, in the `test` job immediately after the `Test` step:
```yaml
      - name: Check incident lifecycle diagram is up to date
        if: matrix.package == 'libs_domain'
        working-directory: libs/domain
        run: |
          uv run python -m domain.diagram > ../../docs/incident-lifecycle.md
          git diff --exit-code ../../docs/incident-lifecycle.md
```

- [ ] **Step 2: Validate CI YAML, simulate the full CI `libs_domain` job locally, and run `scripts/security-audit.py`**

Run:
```bash
uv run python -c "import yaml; data = yaml.safe_load(open('.github/workflows/ci.yml')); assert 'libs_domain' in data['jobs']['detect-changes']['steps'][1]['with']['filters']; print('ci.yml valid')" && \
(cd libs/domain && uv sync --all-extras && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80 && uv run python -m domain.diagram > ../../docs/incident-lifecycle.md && git diff --exit-code ../../docs/incident-lifecycle.md) && \
uv run scripts/security-audit.py
```
Expected:
- `ci.yml valid` printed.
- `libs/domain` lint, format, `mypy --strict`, `pytest --cov` (>= 80%), and diagram drift check all exit `0`.
- `uv run scripts/security-audit.py` exits `0` with 0 pip-audit vulnerabilities.

- [ ] **Step 3: Commit**

```bash
git add .github/workflows/ci.yml
git commit -m "ci: test libs_domain and enforce incident lifecycle diagram drift check"
```
