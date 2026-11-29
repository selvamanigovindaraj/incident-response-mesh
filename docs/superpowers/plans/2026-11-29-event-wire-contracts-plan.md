# Event Bus Wire Contracts Implementation Plan (`libs/events`)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the versioned wire-contract workspace package (`libs/events`) containing all 8 Pydantic v2 event models, `ports.types.Message` wrapping/unwrapping, canonical JSON serialization, a chained `UpcasterRegistry` with a worked v1→v2 example, committed golden fixtures with a CI backwards-compatibility gate, topic documentation, ADR 0005, and a stub publisher/consumer integration test over `InMemoryQueue`.

**Architecture:** `libs/events` depends only on `pydantic>=2.0.0`, `ports`, and `domain` (zero runtime IO, strictly acyclic workspace DAG). Wire models use `ConfigDict(frozen=True, extra="ignore")` for immutability and forward compatibility, `StrictInt`/`StrictBool` so field-type regressions fail compat tests immediately, `UtcDateTime` for canonical UTC `Z` serialization, and `FrozenStrMapping` for immutable metadata. `UpcasterRegistry` transforms raw dicts across major versions before Pydantic validation, while `wrap()`/`unwrap()` integrate with `ports.types.Message` without modifying `libs/ports`.

**Tech Stack:** Python 3.12+, `uv`, Pydantic v2, `ports`, `domain`, `ports-testing` (`InMemoryQueue`), pytest, pytest-asyncio, pytest-cov, ruff, mypy (`--strict`), `tzdata`, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-11-29-event-wire-contracts-design.md`

## Global Constraints

- Runtime dependencies of `libs/events` MUST be `pydantic>=2.0.0`, `ports`, and `domain` ONLY — zero runtime IO, zero modifications to `libs/ports/ports/types.py`.
- All wire models MUST use `ConfigDict(frozen=True, extra="ignore")`, require timezone-aware datetimes (serialized as UTC ISO-8601 ending in `Z`), and require non-empty `event_id`, `incident_id`, `causation_id`, and `produced_by` on ALL 8 events.
- Integer fields MUST use `StrictInt` and boolean fields MUST use `StrictBool` so type flips (`int ↔ str`, `int ↔ bool`, `bool ↔ str`) fail validation immediately.
- `schema_version` MUST be `"<major>.<minor>"` (e.g. `"1.0"`, `"2.0"`); all 8 production events start at `"1.0"`.
- `DEFAULT_REGISTRY` holds only the 8 production v1 events; the worked v1→v2 example (`ExampleMigratedEvent`) lives in `events/upcasting.py` via `build_example_upcaster_registries()`.
- `wrap()` MUST reject `extra_headers` keys colliding with `RESERVED_HEADERS`, and `unwrap()` MUST raise `SchemaVersionMismatchError` when `msg.schema_version` conflicts with `payload["schema_version"]`.
- All Python files in `libs/events` MUST pass `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy . --strict`, and `uv run pytest --cov=. --cov-fail-under=80`.
- `uv run scripts/security-audit.py` MUST pass with 0 vulnerabilities.
- Branch: `feature/event-wire-contracts` (already checked out off `origin/main`). Never stage untracked `patch.py` or `patch_dockerfile.py`.

---

## File Map

| Path | Action | Responsibility |
| :--- | :--- | :--- |
| `libs/events/pyproject.toml` | Create | Workspace package `events` (`pydantic`, `ports`, `domain` runtime; `ports-testing`, `pytest`, `pytest-asyncio`, `pytest-cov`, `ruff`, `mypy`, `tzdata` dev) |
| `libs/events/README.md` | Create | Package readme referenced by `pyproject.toml` |
| `libs/events/events/py.typed` | Create | PEP 561 typed package marker |
| `libs/events/events/errors.py` | Create | Typed error hierarchy (`EventError`, `UnknownEventTypeError`, `EventDeserializationError`, `SchemaVersionMismatchError`, `UpcastCycleError`) |
| `libs/events/events/models.py` | Create | `UtcDateTime`, `FrozenStrMapping`, `MeshEvent`, and all 8 concrete v1 wire event models |
| `libs/events/events/topics.py` | Create | Topic constants (`mesh.alerts.v1`, `mesh.incidents.v1`, `mesh.actions.v1`), `EVENT_TOPICS`, `topic_for_event()` |
| `libs/events/events/upcasting.py` | Create | `EventRegistry`, `UpcasterRegistry`, `DEFAULT_REGISTRY`, `DEFAULT_UPCASTERS`, `ExampleMigratedEvent` + `build_example_upcaster_registries()` |
| `libs/events/events/serialization.py` | Create | `format_utc_timestamp`, `to_canonical_dict`, `dumps_canonical`, `loads_event_dict`, `loads_event`, `RESERVED_HEADERS`, `wrap`, `unwrap` |
| `libs/events/events/__init__.py` | Create | Public API re-exports |
| `libs/events/tests/test_models.py` | Create | Validation, immutability, forward-compat unknown fields, lineage, strict types, topics, envelope errors |
| `libs/events/tests/test_upcasting.py` | Create | Worked v1→v2 migration, multi-hop chains, cycle detection, error handling |
| `libs/events/tests/fixtures/v1/*.json` | Create | 8 production v1 canonical golden fixtures + `example_migrated_v1.json` |
| `libs/events/tests/test_golden_compat.py` | Create | Byte-identical canonical round-trip, fixture completeness, unknown-field forward compat across fixtures, breaking field-type compat test |
| `libs/events/tests/test_pubsub_stub.py` | Create | Stub publisher & consumer over `InMemoryQueue` verifying wrap/unwrap, routing, `trace_context`, `idempotency_key`, lineage, and `ack()` |
| `docs/events.md` | Create | Topic naming convention, routing table, envelope contract, versioning & lineage docs |
| `docs/adr/0005-package-as-schema-registry.md` | Create | ADR documenting `libs/events` + golden fixtures + CI compat tests as schema registry |
| `.github/workflows/ci.yml` | Modify | Add `libs_events` paths-filter to `detect-changes` |
| `uv.lock` | Modify | Updated workspace lockfile including `events` |

---

### Task 1: `libs/events` Core Package (Errors, Models, Topics, Upcasting & Serialization)

**Files:**
- Create: `libs/events/pyproject.toml`
- Create: `libs/events/README.md`
- Create: `libs/events/events/py.typed`
- Create: `libs/events/events/errors.py`
- Create: `libs/events/events/models.py`
- Create: `libs/events/events/topics.py`
- Create: `libs/events/events/upcasting.py`
- Create: `libs/events/events/serialization.py`
- Create: `libs/events/events/__init__.py`
- Create: `libs/events/tests/test_models.py`
- Create: `libs/events/tests/test_upcasting.py`
- Modify: `uv.lock`

**Interfaces:**
- Consumes: `ports.types.Message`, `domain.incident.IncidentState`, `domain.incident.Severity`.
- Produces:
  - `events.errors`: `EventError`, `UnknownEventTypeError`, `EventDeserializationError`, `SchemaVersionMismatchError`, `UpcastCycleError`
  - `events.models`: `MeshEvent`, `AlertReceived`, `IncidentCreated`, `IncidentTransitioned`, `EvidenceAttached`, `ActionRequested`, `ActionResult`, `ApprovalRequested`, `ApprovalDecided`, `format_utc_timestamp`
  - `events.topics`: `TOPIC_ALERTS_V1`, `TOPIC_INCIDENTS_V1`, `TOPIC_ACTIONS_V1`, `EVENT_TOPICS`, `topic_for_event(event_or_type: MeshEvent | str) -> str`
  - `events.upcasting`: `EventRegistry`, `UpcasterRegistry`, `DEFAULT_REGISTRY`, `DEFAULT_UPCASTERS`, `ExampleMigratedEvent`, `upcast_example_v1_to_v2`, `build_example_upcaster_registries()`
  - `events.serialization`: `RESERVED_HEADERS`, `to_canonical_dict`, `dumps_canonical`, `loads_event_dict`, `loads_event`, `wrap`, `unwrap`

- [ ] **Step 1: Scaffold `libs/events` metadata files**

Create `libs/events/README.md`:
```markdown
# events

Versioned event bus wire contracts, envelope wrapping, canonical JSON serialization, and upcasting for the Incident Response Mesh.
```

Create `libs/events/pyproject.toml`:
```toml
[project]
name = "events"
version = "0.1.0"
description = "Versioned event bus wire contracts for Incident Response Mesh"
readme = "README.md"
requires-python = ">=3.12"
dependencies = [
    "pydantic>=2.0.0",
    "ports",
    "domain",
]

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.uv.sources]
ports = { workspace = true }
domain = { workspace = true }
ports-testing = { workspace = true }

[dependency-groups]
dev = [
    "mypy>=2.3.1",
    "ports-testing",
    "pytest>=9.1.1",
    "pytest-asyncio>=0.23.0",
    "pytest-cov>=4.1.0",
    "ruff>=0.16.5",
    "tzdata>=2024.1",
]
```

Create empty `libs/events/events/py.typed` and `libs/events/events/__init__.py`.

- [ ] **Step 2: Write failing tests in `libs/events/tests/test_models.py` and `libs/events/tests/test_upcasting.py`**

Create `libs/events/tests/test_models.py`:
```python
from __future__ import annotations

import json
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import pytest
from domain.incident import IncidentState, Severity
from ports.types import Message
from pydantic import ValidationError

from events import (
    TOPIC_ACTIONS_V1,
    TOPIC_ALERTS_V1,
    TOPIC_INCIDENTS_V1,
    ActionRequested,
    ActionResult,
    AlertReceived,
    ApprovalDecided,
    ApprovalRequested,
    EventDeserializationError,
    EvidenceAttached,
    IncidentCreated,
    IncidentTransitioned,
    SchemaVersionMismatchError,
    UnknownEventTypeError,
    dumps_canonical,
    loads_event,
    topic_for_event,
    unwrap,
    wrap,
)

T0 = datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)


def _alert_event() -> AlertReceived:
    return AlertReceived(
        event_id="evt-001",
        incident_id="inc-001",
        causation_id="alert-ext-001",
        produced_by="alert-ingestor",
        occurred_at=T0,
        alertname="HighErrorRate",
        namespace="victim",
        service="checkout",
        fingerprint="a" * 64,
        severity=Severity.SEV1,
        fired_at=T0,
        labels={"env": "prod"},
        annotations={"summary": "5xx spike"},
    )


def test_all_eight_events_validate_and_route_to_topics() -> None:
    events_and_topics = [
        (_alert_event(), TOPIC_ALERTS_V1),
        (
            IncidentCreated(
                event_id="evt-002",
                incident_id="inc-001",
                causation_id="evt-001",
                produced_by="incident-coordinator",
                occurred_at=T0,
                fingerprint="a" * 64,
                severity=Severity.SEV1,
                initial_state=IncidentState.DETECTED,
                source_alert_count=1,
            ),
            TOPIC_INCIDENTS_V1,
        ),
        (
            IncidentTransitioned(
                event_id="evt-003",
                incident_id="inc-001",
                causation_id="evt-002",
                produced_by="triage-agent",
                occurred_at=T0,
                from_state=IncidentState.DETECTED,
                to_state=IncidentState.TRIAGING,
                actor="triage-agent",
                lease_fence=1,
            ),
            TOPIC_INCIDENTS_V1,
        ),
        (
            EvidenceAttached(
                event_id="evt-004",
                incident_id="inc-001",
                causation_id="evt-003",
                produced_by="triage-agent",
                occurred_at=T0,
                ref_id="ev-1",
                kind="logs",
                uri="blob://ev-1",
                summary="timeout errors",
                collected_at=T0,
            ),
            TOPIC_INCIDENTS_V1,
        ),
        (
            ApprovalRequested(
                event_id="evt-005",
                incident_id="inc-001",
                causation_id="evt-004",
                produced_by="remediation-planner",
                occurred_at=T0,
                approval_id="apr-1",
                plan_id="plan-1",
                summary="Rollback checkout",
                actions=("kubectl rollout undo deploy/checkout -n victim",),
                requested_by="remediation-planner",
            ),
            TOPIC_INCIDENTS_V1,
        ),
        (
            ApprovalDecided(
                event_id="evt-006",
                incident_id="inc-001",
                causation_id="evt-005",
                produced_by="hitl-gateway",
                occurred_at=T0,
                approval_id="apr-1",
                plan_id="plan-1",
                approved=True,
                decided_by="oncall-alice",
                reason="Confirmed regression",
            ),
            TOPIC_INCIDENTS_V1,
        ),
        (
            ActionRequested(
                event_id="evt-007",
                incident_id="inc-001",
                causation_id="evt-006",
                produced_by="remediation-executor",
                occurred_at=T0,
                action_id="act-1",
                plan_id="plan-1",
                action="kubectl rollout undo deploy/checkout -n victim",
                target_namespace="victim",
                target_service="checkout",
                lease_fence=2,
            ),
            TOPIC_ACTIONS_V1,
        ),
        (
            ActionResult(
                event_id="evt-008",
                incident_id="inc-001",
                causation_id="evt-007",
                produced_by="remediation-executor",
                occurred_at=T0,
                action_id="act-1",
                plan_id="plan-1",
                succeeded=True,
                summary="Rollout succeeded",
                output_ref="blob://act-1-out",
            ),
            TOPIC_ACTIONS_V1,
        ),
    ]

    for event, expected_topic in events_and_topics:
        assert event.schema_version == "1.0"
        assert event.incident_id == "inc-001"
        assert bool(event.causation_id.strip())
        assert topic_for_event(event) == expected_topic
        assert topic_for_event(event.event_type) == expected_topic


def test_unknown_topic_raises() -> None:
    with pytest.raises(UnknownEventTypeError):
        topic_for_event("NonExistentEvent")


def test_lineage_and_naive_datetime_and_strict_types_enforced() -> None:
    with pytest.raises(ValidationError):
        IncidentCreated(
            event_id="evt-bad",
            incident_id="   ",
            causation_id="evt-0",
            produced_by="svc",
            occurred_at=T0,
            fingerprint="a" * 64,
            severity=Severity.SEV2,
            source_alert_count=1,
        )

    with pytest.raises(ValidationError):
        IncidentCreated(
            event_id="evt-bad",
            incident_id="inc-1",
            causation_id="",
            produced_by="svc",
            occurred_at=T0,
            fingerprint="a" * 64,
            severity=Severity.SEV2,
            source_alert_count=1,
        )

    naive = datetime(2026, 11, 29, 10, 0, 0)  # noqa: DTZ001
    with pytest.raises(ValidationError, match="timezone-aware"):
        IncidentCreated(
            event_id="evt-bad",
            incident_id="inc-1",
            causation_id="evt-0",
            produced_by="svc",
            occurred_at=naive,
            fingerprint="a" * 64,
            severity=Severity.SEV2,
            source_alert_count=1,
        )

    # StrictInt rejects bool and str
    with pytest.raises(ValidationError):
        IncidentCreated(
            event_id="evt-bad",
            incident_id="inc-1",
            causation_id="evt-0",
            produced_by="svc",
            occurred_at=T0,
            fingerprint="a" * 64,
            severity=Severity.SEV2,
            source_alert_count=True,
        )

    # StrictBool rejects int and str
    with pytest.raises(ValidationError):
        ActionResult(
            event_id="evt-bad",
            incident_id="inc-1",
            causation_id="evt-0",
            produced_by="svc",
            occurred_at=T0,
            action_id="act-1",
            plan_id="plan-1",
            succeeded="true",  # type: ignore[arg-type]
            summary="bad",
        )


def test_forward_compat_unknown_fields_tolerated_on_read() -> None:
    raw = json.loads(dumps_canonical(_alert_event()))
    raw["future_field"] = "hello-from-v1.1"
    raw["future_nested"] = {"score": 99}
    decoded = loads_event(json.dumps(raw))
    assert isinstance(decoded, AlertReceived)
    assert decoded.event_id == "evt-001"
    assert not hasattr(decoded, "future_field")


def test_metadata_is_immutable_and_non_utc_timestamps_normalize_to_utc_z() -> None:
    caller_labels = {"env": "prod"}
    ny_time = datetime(2026, 11, 29, 5, 0, 0, tzinfo=ZoneInfo("America/New_York"))
    ev = AlertReceived(
        event_id="evt-ny",
        incident_id="inc-ny",
        causation_id="ext-ny",
        produced_by="ingestor",
        occurred_at=ny_time,
        alertname="HighLatency",
        namespace="victim",
        service="cart",
        fingerprint="b" * 64,
        severity=Severity.SEV2,
        fired_at=ny_time,
        labels=caller_labels,
    )
    caller_labels["env"] = "mutated"
    assert ev.labels["env"] == "prod"
    with pytest.raises(TypeError):
        ev.labels["env"] = "other"  # type: ignore[index]

    raw = dumps_canonical(ev).decode("utf-8")
    assert '"occurred_at":"2026-11-29T10:00:00Z"' in raw
    assert '"fired_at":"2026-11-29T10:00:00Z"' in raw


def test_wrap_and_unwrap_message_envelope_and_error_cases() -> None:
    ev = _alert_event()
    msg = wrap(
        ev,
        trace_context={"traceparent": "00-abc-def-01"},
        extra_headers={"x-source": "webhook"},
    )
    assert isinstance(msg, Message)
    assert msg.idempotency_key == ev.event_id
    assert msg.schema_version == "1.0"
    assert msg.trace_context == {"traceparent": "00-abc-def-01"}
    assert msg.headers["event_type"] == "AlertReceived"
    assert msg.headers["produced_by"] == "alert-ingestor"
    assert msg.headers["occurred_at"] == "2026-11-29T10:00:00Z"
    assert msg.headers["incident_id"] == "inc-001"
    assert msg.headers["causation_id"] == "alert-ext-001"
    assert msg.headers["x-source"] == "webhook"

    unwrapped = unwrap(msg)
    assert unwrapped == ev

    # Reserved header collision rejected
    with pytest.raises(ValueError, match="reserved"):
        wrap(ev, extra_headers={"event_type": "Spoofed"})

    # Schema version mismatch between envelope and payload rejected
    mismatched = msg.model_copy(update={"schema_version": "2.0"})
    with pytest.raises(SchemaVersionMismatchError):
        unwrap(mismatched)

    # Header/payload event_type mismatch rejected
    bad_hdr = msg.model_copy(
        update={"headers": {**msg.headers, "event_type": "IncidentCreated"}}
    )
    with pytest.raises(EventDeserializationError, match="event_type"):
        unwrap(bad_hdr)

    # Invalid JSON rejected
    with pytest.raises(EventDeserializationError):
        loads_event(b"not-json")

    with pytest.raises(EventDeserializationError):
        loads_event(b'["not-an-object"]')
```

Create `libs/events/tests/test_upcasting.py`:
```python
from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from events import (
    EventRegistry,
    ExampleMigratedEvent,
    MeshEvent,
    UpcastCycleError,
    UpcasterRegistry,
    build_example_upcaster_registries,
    loads_event,
    unwrap,
    wrap,
)

T0 = datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)


def test_worked_v1_to_v2_example_upcasts_through_loads_and_unwrap() -> None:
    registry, upcasters = build_example_upcaster_registries()

    v1_payload: dict[str, Any] = {
        "causation_id": "evt-root-1",
        "event_id": "evt-ex-1",
        "event_type": "ExampleMigratedEvent",
        "incident_id": "inc-ex-1",
        "occurred_at": "2026-11-29T10:00:00Z",
        "produced_by": "legacy-worker",
        "schema_version": "1.0",
        "summary": "db latency spike",
    }

    migrated = loads_event(
        json.dumps(v1_payload),
        registry=registry,
        upcasters=upcasters,
    )
    assert isinstance(migrated, ExampleMigratedEvent)
    assert migrated.schema_version == "2.0"
    assert migrated.title == "db latency spike"
    assert migrated.severity_score == 50

    # Round-trip v2 through Message envelope
    msg = wrap(migrated)
    assert msg.schema_version == "2.0"
    assert unwrap(msg, registry=registry, upcasters=upcasters) == migrated


def test_multi_hop_upcast_chain_and_cycle_detection() -> None:
    class _V3Event(MeshEvent):
        event_type: str = "MultiHopEvent"
        schema_version: str = "3.0"
        label: str
        priority: int

    registry = EventRegistry()
    registry.register("MultiHopEvent", _V3Event)

    upcasters = UpcasterRegistry()
    upcasters.register(
        "MultiHopEvent",
        "1.0",
        "2.0",
        lambda d: {**d, "label": d.pop("old_name")},
    )
    upcasters.register(
        "MultiHopEvent",
        "2.0",
        "3.0",
        lambda d: {**d, "priority": 10},
    )

    v1 = {
        "event_id": "evt-mh-1",
        "event_type": "MultiHopEvent",
        "schema_version": "1.0",
        "incident_id": "inc-1",
        "causation_id": "evt-0",
        "produced_by": "worker",
        "occurred_at": "2026-11-29T10:00:00Z",
        "old_name": "redis-stall",
    }
    res = loads_event(json.dumps(v1), registry=registry, upcasters=upcasters)
    assert isinstance(res, _V3Event)
    assert res.schema_version == "3.0"
    assert res.label == "redis-stall"
    assert res.priority == 10

    # Cycle detection
    cyclic = UpcasterRegistry()
    cyclic.register("LoopEvent", "1.0", "2.0", lambda d: d)
    cyclic.register("LoopEvent", "2.0", "1.0", lambda d: d)
    with pytest.raises(UpcastCycleError):
        cyclic.upcast("LoopEvent", {"schema_version": "1.0"})

    # Self-loop rejected at registration
    with pytest.raises(ValueError, match="different"):
        cyclic.register("SelfLoop", "1.0", "1.0", lambda d: d)
```

- [ ] **Step 3: Lock dependencies and run tests to confirm RED**

Run:
```bash
uv lock && (cd libs/events && uv sync --all-extras && uv run pytest tests/test_models.py tests/test_upcasting.py -v)
```
Expected: FAIL with `ImportError` (package exports not implemented yet).

- [ ] **Step 4: Implement `errors.py`, `models.py`, `topics.py`, `upcasting.py`, `serialization.py`, and `__init__.py`**

Create `libs/events/events/errors.py`:
```python
from __future__ import annotations


class EventError(Exception):
    """Base error for event wire-contract operations."""


class UnknownEventTypeError(EventError):
    """Raised when an event_type is not registered."""


class EventDeserializationError(EventError):
    """Raised when a wire payload or Message cannot be deserialized."""


class SchemaVersionMismatchError(EventDeserializationError):
    """Raised when Message.schema_version disagrees with payload schema_version."""


class UpcastCycleError(EventError):
    """Raised when an upcaster chain loops back to a previously visited version."""
```

Create `libs/events/events/models.py`:
```python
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
        raise ValueError(
            f"schema_version must match '<major>.<minor>' (got {value!r})"
        )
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

    @field_validator("event_id", "event_type", "incident_id", "causation_id", "produced_by")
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

    @field_validator("action_id", "plan_id", "action", "target_namespace", "target_service")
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
```

Create `libs/events/events/topics.py`:
```python
from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from events.errors import UnknownEventTypeError
from events.models import MeshEvent

TOPIC_ALERTS_V1 = "mesh.alerts.v1"
TOPIC_INCIDENTS_V1 = "mesh.incidents.v1"
TOPIC_ACTIONS_V1 = "mesh.actions.v1"

EVENT_TOPICS: Mapping[str, str] = MappingProxyType(
    {
        "AlertReceived": TOPIC_ALERTS_V1,
        "IncidentCreated": TOPIC_INCIDENTS_V1,
        "IncidentTransitioned": TOPIC_INCIDENTS_V1,
        "EvidenceAttached": TOPIC_INCIDENTS_V1,
        "ApprovalRequested": TOPIC_INCIDENTS_V1,
        "ApprovalDecided": TOPIC_INCIDENTS_V1,
        "ActionRequested": TOPIC_ACTIONS_V1,
        "ActionResult": TOPIC_ACTIONS_V1,
    }
)


def topic_for_event(event_or_type: MeshEvent | str) -> str:
    """Return the canonical bus topic name for a MeshEvent or event_type string."""
    event_type = (
        event_or_type.event_type
        if isinstance(event_or_type, MeshEvent)
        else event_or_type
    )
    topic = EVENT_TOPICS.get(event_type)
    if topic is None:
        raise UnknownEventTypeError(f"No topic mapped for event_type '{event_type}'")
    return topic
```

Create `libs/events/events/upcasting.py`:
```python
from __future__ import annotations

import copy
from collections.abc import Callable, Mapping
from typing import Any, Literal

from pydantic import Field, StrictInt, field_validator

from events.errors import (
    EventDeserializationError,
    UnknownEventTypeError,
    UpcastCycleError,
)
from events.models import (
    ActionRequested,
    ActionResult,
    AlertReceived,
    ApprovalDecided,
    ApprovalRequested,
    EvidenceAttached,
    IncidentCreated,
    IncidentTransitioned,
    MeshEvent,
)

UpcastFn = Callable[[dict[str, Any]], dict[str, Any]]


class EventRegistry:
    """Maps event_type names to their current Pydantic MeshEvent classes."""

    def __init__(self, initial: Mapping[str, type[MeshEvent]] | None = None) -> None:
        self._models: dict[str, type[MeshEvent]] = dict(initial or {})

    def register(self, event_type: str, model_cls: type[MeshEvent]) -> None:
        if event_type in self._models:
            raise ValueError(f"event_type '{event_type}' is already registered")
        self._models[event_type] = model_cls

    def get(self, event_type: str) -> type[MeshEvent]:
        model_cls = self._models.get(event_type)
        if model_cls is None:
            raise UnknownEventTypeError(f"Unknown event_type '{event_type}'")
        return model_cls

    def event_types(self) -> frozenset[str]:
        return frozenset(self._models)

    def copy(self) -> EventRegistry:
        return EventRegistry(self._models)


class UpcasterRegistry:
    """Chains dict-level schema migrations across major versions before validation."""

    def __init__(
        self,
        initial: Mapping[tuple[str, str], tuple[str, UpcastFn]] | None = None,
    ) -> None:
        self._upcasters: dict[tuple[str, str], tuple[str, UpcastFn]] = dict(
            initial or {}
        )

    def register(
        self,
        event_type: str,
        from_version: str,
        to_version: str,
        fn: UpcastFn,
    ) -> None:
        if from_version == to_version:
            raise ValueError("from_version and to_version must be different")
        key = (event_type, from_version)
        if key in self._upcasters:
            raise ValueError(
                f"Upcaster already registered for ({event_type!r}, {from_version!r})"
            )
        self._upcasters[key] = (to_version, fn)

    def upcast(self, event_type: str, payload: Mapping[str, Any]) -> dict[str, Any]:
        current = copy.deepcopy(dict(payload))
        version = current.get("schema_version")
        if not isinstance(version, str) or not version.strip():
            raise EventDeserializationError(
                "Event payload missing non-empty string 'schema_version'"
            )

        visited: set[str] = {version}
        while (event_type, version) in self._upcasters:
            to_version, fn = self._upcasters[(event_type, version)]
            if to_version in visited:
                raise UpcastCycleError(
                    f"Upcaster cycle detected for '{event_type}': revisited '{to_version}'"
                )
            current = fn(current)
            current["schema_version"] = to_version
            version = to_version
            visited.add(version)
        return current

    def copy(self) -> UpcasterRegistry:
        return UpcasterRegistry(self._upcasters)


DEFAULT_REGISTRY = EventRegistry(
    {
        "AlertReceived": AlertReceived,
        "IncidentCreated": IncidentCreated,
        "IncidentTransitioned": IncidentTransitioned,
        "EvidenceAttached": EvidenceAttached,
        "ActionRequested": ActionRequested,
        "ActionResult": ActionResult,
        "ApprovalRequested": ApprovalRequested,
        "ApprovalDecided": ApprovalDecided,
    }
)

DEFAULT_UPCASTERS = UpcasterRegistry()


class ExampleMigratedEvent(MeshEvent):
    """Worked v2 event model demonstrating v1 -> v2 upcasting without touching v1 contracts."""

    event_type: Literal["ExampleMigratedEvent"] = "ExampleMigratedEvent"
    schema_version: Literal["2.0"] = "2.0"
    title: str
    severity_score: StrictInt = Field(ge=1, le=100)

    @field_validator("title")
    @classmethod
    def _validate_title(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("title must be non-empty")
        return value


def upcast_example_v1_to_v2(payload: dict[str, Any]) -> dict[str, Any]:
    """Migrate ExampleMigratedEvent v1 ('summary') -> v2 ('title', 'severity_score')."""
    migrated = dict(payload)
    if "summary" in migrated and "title" not in migrated:
        migrated["title"] = migrated.pop("summary")
    migrated.setdefault("severity_score", 50)
    return migrated


def build_example_upcaster_registries() -> tuple[EventRegistry, UpcasterRegistry]:
    """Return isolated copies of the default registries with ExampleMigratedEvent v1->v2 wired."""
    registry = DEFAULT_REGISTRY.copy()
    registry.register("ExampleMigratedEvent", ExampleMigratedEvent)

    upcasters = DEFAULT_UPCASTERS.copy()
    upcasters.register(
        "ExampleMigratedEvent",
        "1.0",
        "2.0",
        upcast_example_v1_to_v2,
    )
    return registry, upcasters
```

Create `libs/events/events/serialization.py`:
```python
from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from ports.types import Message

from events.errors import EventDeserializationError, SchemaVersionMismatchError
from events.models import MeshEvent, format_utc_timestamp
from events.upcasting import (
    DEFAULT_REGISTRY,
    DEFAULT_UPCASTERS,
    EventRegistry,
    UpcasterRegistry,
)

RESERVED_HEADERS: frozenset[str] = frozenset(
    {"event_type", "produced_by", "occurred_at", "incident_id", "causation_id"}
)


def to_canonical_dict(event: MeshEvent) -> dict[str, Any]:
    """Convert a MeshEvent to a JSON-ready dict with canonical UTC 'Z' timestamps."""
    return event.model_dump(mode="json")


def dumps_canonical(event: MeshEvent) -> bytes:
    """Serialize a MeshEvent to deterministic canonical UTF-8 JSON bytes."""
    return json.dumps(
        to_canonical_dict(event),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


def loads_event_dict(
    data: Mapping[str, Any],
    *,
    registry: EventRegistry = DEFAULT_REGISTRY,
    upcasters: UpcasterRegistry = DEFAULT_UPCASTERS,
) -> MeshEvent:
    """Upcast and validate a parsed event dictionary into its registered MeshEvent subclass."""
    event_type = data.get("event_type")
    if not isinstance(event_type, str) or not event_type.strip():
        raise EventDeserializationError(
            "Event payload missing non-empty string 'event_type'"
        )
    schema_version = data.get("schema_version")
    if not isinstance(schema_version, str) or not schema_version.strip():
        raise EventDeserializationError(
            "Event payload missing non-empty string 'schema_version'"
        )

    upcasted = upcasters.upcast(event_type, data)
    model_cls = registry.get(event_type)
    return model_cls.model_validate(upcasted)


def loads_event(
    raw: bytes | str,
    *,
    registry: EventRegistry = DEFAULT_REGISTRY,
    upcasters: UpcasterRegistry = DEFAULT_UPCASTERS,
) -> MeshEvent:
    """Deserialize canonical or standard JSON into a validated MeshEvent."""
    try:
        parsed = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise EventDeserializationError(f"Invalid JSON payload: {exc}") from exc

    if not isinstance(parsed, dict):
        raise EventDeserializationError("Event JSON root must be an object")

    return loads_event_dict(parsed, registry=registry, upcasters=upcasters)


def wrap(
    event: MeshEvent,
    *,
    trace_context: Mapping[str, str] | None = None,
    idempotency_key: str | None = None,
    extra_headers: Mapping[str, str] | None = None,
) -> Message:
    """Wrap a MeshEvent inside the 1.3 ports.types.Message envelope."""
    headers: dict[str, str] = {}
    if extra_headers:
        collisions = RESERVED_HEADERS.intersection(extra_headers)
        if collisions:
            raise ValueError(
                f"extra_headers cannot override reserved headers: {sorted(collisions)}"
            )
        headers.update(extra_headers)

    key = event.event_id if idempotency_key is None else idempotency_key
    if not key.strip():
        raise ValueError("idempotency_key must be a non-empty string")

    headers.update(
        {
            "event_type": event.event_type,
            "produced_by": event.produced_by,
            "occurred_at": format_utc_timestamp(event.occurred_at),
            "incident_id": event.incident_id,
            "causation_id": event.causation_id,
        }
    )

    return Message(
        payload=to_canonical_dict(event),
        headers=headers,
        trace_context=dict(trace_context or {}),
        idempotency_key=key,
        schema_version=event.schema_version,
    )


def unwrap(
    msg: Message,
    *,
    registry: EventRegistry = DEFAULT_REGISTRY,
    upcasters: UpcasterRegistry = DEFAULT_UPCASTERS,
) -> MeshEvent:
    """Unwrap and validate a MeshEvent from a ports.types.Message envelope."""
    payload = dict(msg.payload)

    payload_version = payload.get("schema_version")
    if payload_version is None:
        payload["schema_version"] = msg.schema_version
    elif payload_version != msg.schema_version:
        raise SchemaVersionMismatchError(
            f"Envelope schema_version {msg.schema_version!r} disagrees with "
            f"payload schema_version {payload_version!r}"
        )

    header_event_type = msg.headers.get("event_type")
    payload_event_type = payload.get("event_type")
    if (
        header_event_type is not None
        and payload_event_type is not None
        and header_event_type != payload_event_type
    ):
        raise EventDeserializationError(
            f"Envelope header event_type {header_event_type!r} disagrees with "
            f"payload event_type {payload_event_type!r}"
        )

    return loads_event_dict(payload, registry=registry, upcasters=upcasters)
```

Update `libs/events/events/__init__.py`:
```python
from events.errors import (
    EventDeserializationError,
    EventError,
    SchemaVersionMismatchError,
    UnknownEventTypeError,
    UpcastCycleError,
)
from events.models import (
    ActionRequested,
    ActionResult,
    AlertReceived,
    ApprovalDecided,
    ApprovalRequested,
    EvidenceAttached,
    FrozenStrMapping,
    IncidentCreated,
    IncidentTransitioned,
    MeshEvent,
    UtcDateTime,
    format_utc_timestamp,
)
from events.serialization import (
    RESERVED_HEADERS,
    dumps_canonical,
    loads_event,
    loads_event_dict,
    to_canonical_dict,
    unwrap,
    wrap,
)
from events.topics import (
    EVENT_TOPICS,
    TOPIC_ACTIONS_V1,
    TOPIC_ALERTS_V1,
    TOPIC_INCIDENTS_V1,
    topic_for_event,
)
from events.upcasting import (
    DEFAULT_REGISTRY,
    DEFAULT_UPCASTERS,
    EventRegistry,
    ExampleMigratedEvent,
    UpcasterRegistry,
    build_example_upcaster_registries,
    upcast_example_v1_to_v2,
)

__all__ = [
    "DEFAULT_REGISTRY",
    "DEFAULT_UPCASTERS",
    "EVENT_TOPICS",
    "RESERVED_HEADERS",
    "TOPIC_ACTIONS_V1",
    "TOPIC_ALERTS_V1",
    "TOPIC_INCIDENTS_V1",
    "ActionRequested",
    "ActionResult",
    "AlertReceived",
    "ApprovalDecided",
    "ApprovalRequested",
    "EventDeserializationError",
    "EventError",
    "EventRegistry",
    "EvidenceAttached",
    "ExampleMigratedEvent",
    "FrozenStrMapping",
    "IncidentCreated",
    "IncidentTransitioned",
    "MeshEvent",
    "SchemaVersionMismatchError",
    "UnknownEventTypeError",
    "UpcastCycleError",
    "UpcasterRegistry",
    "UtcDateTime",
    "build_example_upcaster_registries",
    "dumps_canonical",
    "format_utc_timestamp",
    "loads_event",
    "loads_event_dict",
    "to_canonical_dict",
    "topic_for_event",
    "unwrap",
    "upcast_example_v1_to_v2",
    "wrap",
]
```

- [ ] **Step 5: Run ruff, mypy --strict, and pytest with coverage**

Run:
```bash
cd libs/events && \
uv run ruff format . && \
uv run ruff check . && \
uv run ruff format --check . && \
uv run mypy . --strict && \
uv run pytest --cov=. --cov-fail-under=80 -v
```
Expected: `ruff`, `mypy --strict`, and all tests pass with coverage >= 80%.

- [ ] **Step 6: Commit**

```bash
git add libs/events uv.lock
git commit -m "feat(events): add versioned wire event models, envelope integration, and upcaster registry"
```

---

### Task 2: Golden Fixtures, Canonical Round-Trip & Breaking-Change Compat Tests

**Files:**
- Create: `libs/events/tests/fixtures/v1/alert_received.json`
- Create: `libs/events/tests/fixtures/v1/incident_created.json`
- Create: `libs/events/tests/fixtures/v1/incident_transitioned.json`
- Create: `libs/events/tests/fixtures/v1/evidence_attached.json`
- Create: `libs/events/tests/fixtures/v1/action_requested.json`
- Create: `libs/events/tests/fixtures/v1/action_result.json`
- Create: `libs/events/tests/fixtures/v1/approval_requested.json`
- Create: `libs/events/tests/fixtures/v1/approval_decided.json`
- Create: `libs/events/tests/fixtures/v1/example_migrated_v1.json`
- Create: `libs/events/tests/test_golden_compat.py`

**Interfaces:**
- Consumes: `events` (`DEFAULT_REGISTRY`, `EventRegistry`, `IncidentCreated`, `ActionResult`, `ExampleMigratedEvent`, `build_example_upcaster_registries`, `dumps_canonical`, `loads_event`, `unwrap`, `wrap`).
- Produces: 9 committed canonical golden fixture files + CI-enforced backwards/forwards compatibility test suite.

- [ ] **Step 1: Create the 9 canonical JSON golden fixtures in `libs/events/tests/fixtures/v1/`**

Create each file with exact canonical JSON (sorted keys, `separators=(",", ":")`, no trailing newline):

`libs/events/tests/fixtures/v1/alert_received.json`:
```json
{"alertname":"HighErrorRate","annotations":{"summary":"5xx spike in checkout"},"causation_id":"alert-ext-001","event_id":"evt-001","event_type":"AlertReceived","fingerprint":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","fired_at":"2026-11-29T10:00:00Z","incident_id":"inc-001","labels":{"env":"prod"},"namespace":"victim","occurred_at":"2026-11-29T10:00:00Z","produced_by":"alert-ingestor","schema_version":"1.0","service":"checkout","severity":"SEV1"}
```

`libs/events/tests/fixtures/v1/incident_created.json`:
```json
{"causation_id":"evt-001","event_id":"evt-002","event_type":"IncidentCreated","fingerprint":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","incident_id":"inc-001","initial_state":"DETECTED","occurred_at":"2026-11-29T10:00:01Z","produced_by":"incident-coordinator","schema_version":"1.0","severity":"SEV1","source_alert_count":1}
```

`libs/events/tests/fixtures/v1/incident_transitioned.json`:
```json
{"actor":"triage-agent","causation_id":"evt-002","event_id":"evt-003","event_type":"IncidentTransitioned","from_state":"DETECTED","incident_id":"inc-001","lease_fence":1,"occurred_at":"2026-11-29T10:00:02Z","produced_by":"triage-agent","reason":null,"schema_version":"1.0","to_state":"TRIAGING"}
```

`libs/events/tests/fixtures/v1/evidence_attached.json`:
```json
{"causation_id":"evt-003","collected_at":"2026-11-29T10:00:03Z","event_id":"evt-004","event_type":"EvidenceAttached","incident_id":"inc-001","kind":"logs","occurred_at":"2026-11-29T10:00:03Z","produced_by":"triage-agent","ref_id":"ev-001","schema_version":"1.0","summary":"HTTP 502 spike from payment-gateway","uri":"blob://ev-001"}
```

`libs/events/tests/fixtures/v1/approval_requested.json`:
```json
{"actions":["kubectl rollout undo deploy/checkout -n victim"],"approval_id":"apr-001","causation_id":"evt-004","event_id":"evt-005","event_type":"ApprovalRequested","incident_id":"inc-001","occurred_at":"2026-11-29T10:00:04Z","plan_id":"plan-001","produced_by":"remediation-planner","requested_by":"remediation-planner","schema_version":"1.0","summary":"Rollback checkout deployment"}
```

`libs/events/tests/fixtures/v1/approval_decided.json`:
```json
{"approval_id":"apr-001","approved":true,"causation_id":"evt-005","decided_by":"oncall-alice","event_id":"evt-006","event_type":"ApprovalDecided","incident_id":"inc-001","occurred_at":"2026-11-29T10:00:05Z","plan_id":"plan-001","produced_by":"hitl-gateway","reason":"Verified bad release","schema_version":"1.0"}
```

`libs/events/tests/fixtures/v1/action_requested.json`:
```json
{"action":"kubectl rollout undo deploy/checkout -n victim","action_id":"act-001","causation_id":"evt-006","event_id":"evt-007","event_type":"ActionRequested","incident_id":"inc-001","lease_fence":2,"occurred_at":"2026-11-29T10:00:06Z","plan_id":"plan-001","produced_by":"remediation-executor","schema_version":"1.0","target_namespace":"victim","target_service":"checkout"}
```

`libs/events/tests/fixtures/v1/action_result.json`:
```json
{"action_id":"act-001","causation_id":"evt-007","error":null,"event_id":"evt-008","event_type":"ActionResult","incident_id":"inc-001","occurred_at":"2026-11-29T10:00:07Z","output_ref":"blob://act-001-out","plan_id":"plan-001","produced_by":"remediation-executor","schema_version":"1.0","succeeded":true,"summary":"Rollout undo completed cleanly"}
```

`libs/events/tests/fixtures/v1/example_migrated_v1.json`:
```json
{"causation_id":"evt-root-1","event_id":"evt-ex-001","event_type":"ExampleMigratedEvent","incident_id":"inc-ex-001","occurred_at":"2026-11-29T10:00:00Z","produced_by":"legacy-worker","schema_version":"1.0","summary":"db latency spike"}
```

- [ ] **Step 2: Write `libs/events/tests/test_golden_compat.py`**

Create `libs/events/tests/test_golden_compat.py`:
```python
from __future__ import annotations

import json
from pathlib import Path

import pytest
from ports.types import Message
from pydantic import ValidationError

from events import (
    DEFAULT_REGISTRY,
    ActionResult,
    EventRegistry,
    ExampleMigratedEvent,
    IncidentCreated,
    build_example_upcaster_registries,
    dumps_canonical,
    loads_event,
    unwrap,
)

_V1_FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures" / "v1"
_PRODUCTION_FIXTURES = sorted(
    p for p in _V1_FIXTURES_DIR.glob("*.json") if p.name != "example_migrated_v1.json"
)


def test_every_registered_event_has_a_golden_v1_fixture() -> None:
    seen_event_types: set[str] = set()
    for fixture_path in _PRODUCTION_FIXTURES:
        data = json.loads(fixture_path.read_bytes())
        seen_event_types.add(str(data["event_type"]))

    assert seen_event_types == DEFAULT_REGISTRY.event_types()


@pytest.mark.parametrize("fixture_path", _PRODUCTION_FIXTURES, ids=lambda p: p.name)
def test_golden_fixture_round_trips_byte_identical(fixture_path: Path) -> None:
    raw_bytes = fixture_path.read_bytes().strip()
    event = loads_event(raw_bytes)
    assert dumps_canonical(event) == raw_bytes
    assert bool(event.incident_id.strip())
    assert bool(event.causation_id.strip())


@pytest.mark.parametrize("fixture_path", _PRODUCTION_FIXTURES, ids=lambda p: p.name)
def test_golden_fixture_tolerates_unknown_future_fields(fixture_path: Path) -> None:
    payload = json.loads(fixture_path.read_bytes())
    payload["unknown_additive_field"] = "v1.1-extra"
    payload["unknown_nested_object"] = {"flag": True}
    event = loads_event(json.dumps(payload))
    assert event.event_type == payload["event_type"]
    assert not hasattr(event, "unknown_additive_field")


def test_example_v1_fixture_upcasts_through_v2_code_path() -> None:
    registry, upcasters = build_example_upcaster_registries()
    raw = (_V1_FIXTURES_DIR / "example_migrated_v1.json").read_bytes().strip()

    migrated = loads_event(raw, registry=registry, upcasters=upcasters)
    assert isinstance(migrated, ExampleMigratedEvent)
    assert migrated.schema_version == "2.0"
    assert migrated.title == "db latency spike"
    assert migrated.severity_score == 50

    # Also verify via Message envelope unwrap path
    raw_dict = json.loads(raw)
    msg = Message(
        payload=raw_dict,
        headers={"event_type": "ExampleMigratedEvent"},
        idempotency_key=raw_dict["event_id"],
        schema_version="1.0",
    )
    unwrapped = unwrap(msg, registry=registry, upcasters=upcasters)
    assert unwrapped == migrated


def test_changing_existing_field_type_fails_golden_compat_check() -> None:
    # Simulate an accidental breaking type change on IncidentCreated.source_alert_count (int -> str)
    class _BrokenIncidentCreated(IncidentCreated):
        source_alert_count: str  # type: ignore[assignment]

    broken_registry = EventRegistry({"IncidentCreated": _BrokenIncidentCreated})
    raw_incident_created = (_V1_FIXTURES_DIR / "incident_created.json").read_bytes()
    with pytest.raises(ValidationError):
        loads_event(raw_incident_created, registry=broken_registry)

    # Simulate an accidental breaking type change on ActionResult.succeeded (bool -> int)
    class _BrokenActionResult(ActionResult):
        succeeded: str  # type: ignore[assignment]

    broken_action_registry = EventRegistry({"ActionResult": _BrokenActionResult})
    raw_action_result = (_V1_FIXTURES_DIR / "action_result.json").read_bytes()
    with pytest.raises(ValidationError):
        loads_event(raw_action_result, registry=broken_action_registry)
```

- [ ] **Step 3: Verify lint, format, mypy --strict, and pytest**

Run:
```bash
cd libs/events && \
uv run ruff check . && \
uv run ruff format --check . && \
uv run mypy . --strict && \
uv run pytest --cov=. --cov-fail-under=80 -v
```
Expected: All golden fixture round-trip, forward-compat, upcaster, and breaking-type tests pass cleanly with >= 80% coverage.

- [ ] **Step 4: Commit**

```bash
git add libs/events/tests/fixtures libs/events/tests/test_golden_compat.py
git commit -m "test(events): add v1 golden fixtures, byte-identical round-trip, and compat tests"
```

---

### Task 3: Stub Publisher / Consumer Integration Test Over `InMemoryQueue`

**Files:**
- Create: `libs/events/tests/test_pubsub_stub.py`

**Interfaces:**
- Consumes: `ports.interfaces.Queue`, `ports_testing.fakes.InMemoryQueue`, `events` (`wrap`, `unwrap`, `topic_for_event`, all 8 event models).
- Produces: End-to-end stub publisher/consumer test verifying bus publishing, topic routing, `trace_context`, `idempotency_key`, routing headers, `ack()`, and full 8-event causal lineage chain.

- [ ] **Step 1: Create `libs/events/tests/test_pubsub_stub.py`**

Create `libs/events/tests/test_pubsub_stub.py`:
```python
from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from domain.incident import IncidentState, Severity
from ports.interfaces import Queue
from ports_testing.fakes import InMemoryQueue

from events import (
    TOPIC_ACTIONS_V1,
    TOPIC_ALERTS_V1,
    TOPIC_INCIDENTS_V1,
    ActionRequested,
    ActionResult,
    AlertReceived,
    ApprovalDecided,
    ApprovalRequested,
    EvidenceAttached,
    IncidentCreated,
    IncidentTransitioned,
    MeshEvent,
    topic_for_event,
    unwrap,
    wrap,
)

T0 = datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)


class _StubPublisher:
    def __init__(self, queue: Queue) -> None:
        self._queue = queue

    async def publish_event(
        self,
        event: MeshEvent,
        *,
        trace_context: dict[str, str],
    ) -> str:
        topic = topic_for_event(event)
        msg = wrap(event, trace_context=trace_context)
        await self._queue.publish(topic, msg)
        return topic


class _StubConsumer:
    def __init__(self, queue: Queue, group: str) -> None:
        self._queue = queue
        self._group = group

    async def read_batch(
        self, topic: str, count: int
    ) -> list[tuple[MeshEvent, dict[str, str], dict[str, str]]]:
        received: list[tuple[MeshEvent, dict[str, str], dict[str, str]]] = []
        stream = self._queue.consume(topic, self._group)
        for _ in range(count):
            msg = await anext(stream)
            event = unwrap(msg)
            await self._queue.ack(msg)
            received.append((event, dict(msg.headers), dict(msg.trace_context)))
        return received


@pytest.mark.asyncio
async def test_stub_publisher_consumer_full_eight_event_lineage() -> None:
    queue = InMemoryQueue()
    publisher = _StubPublisher(queue)
    consumer = _StubConsumer(queue, group="mesh-test-group")
    trace = {"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}

    chain: list[MeshEvent] = [
        AlertReceived(
            event_id="evt-1",
            incident_id="inc-42",
            causation_id="webhook-alert-99",
            produced_by="alert-ingestor",
            occurred_at=T0,
            alertname="HighErrorRate",
            namespace="victim",
            service="checkout",
            fingerprint="c" * 64,
            severity=Severity.SEV1,
            fired_at=T0,
            labels={"env": "prod"},
        ),
        IncidentCreated(
            event_id="evt-2",
            incident_id="inc-42",
            causation_id="evt-1",
            produced_by="incident-coordinator",
            occurred_at=T0 + timedelta(seconds=1),
            fingerprint="c" * 64,
            severity=Severity.SEV1,
            initial_state=IncidentState.DETECTED,
            source_alert_count=1,
        ),
        IncidentTransitioned(
            event_id="evt-3",
            incident_id="inc-42",
            causation_id="evt-2",
            produced_by="triage-agent",
            occurred_at=T0 + timedelta(seconds=2),
            from_state=IncidentState.DETECTED,
            to_state=IncidentState.TRIAGING,
            actor="triage-agent",
            lease_fence=1,
        ),
        EvidenceAttached(
            event_id="evt-4",
            incident_id="inc-42",
            causation_id="evt-3",
            produced_by="triage-agent",
            occurred_at=T0 + timedelta(seconds=3),
            ref_id="ev-42",
            kind="metrics",
            uri="blob://ev-42",
            summary="error rate 18%",
            collected_at=T0 + timedelta(seconds=3),
        ),
        ApprovalRequested(
            event_id="evt-5",
            incident_id="inc-42",
            causation_id="evt-4",
            produced_by="remediation-planner",
            occurred_at=T0 + timedelta(seconds=4),
            approval_id="apr-42",
            plan_id="plan-42",
            summary="Rollback checkout",
            actions=("kubectl rollout undo deploy/checkout -n victim",),
            requested_by="remediation-planner",
        ),
        ApprovalDecided(
            event_id="evt-6",
            incident_id="inc-42",
            causation_id="evt-5",
            produced_by="hitl-gateway",
            occurred_at=T0 + timedelta(seconds=5),
            approval_id="apr-42",
            plan_id="plan-42",
            approved=True,
            decided_by="oncall-alice",
            reason="Approved",
        ),
        ActionRequested(
            event_id="evt-7",
            incident_id="inc-42",
            causation_id="evt-6",
            produced_by="remediation-executor",
            occurred_at=T0 + timedelta(seconds=6),
            action_id="act-42",
            plan_id="plan-42",
            action="kubectl rollout undo deploy/checkout -n victim",
            target_namespace="victim",
            target_service="checkout",
            lease_fence=2,
        ),
        ActionResult(
            event_id="evt-8",
            incident_id="inc-42",
            causation_id="evt-7",
            produced_by="remediation-executor",
            occurred_at=T0 + timedelta(seconds=7),
            action_id="act-42",
            plan_id="plan-42",
            succeeded=True,
            summary="Rollback finished",
            output_ref="blob://act-42-log",
        ),
    ]

    for event in chain:
        await publisher.publish_event(event, trace_context=trace)

    alerts = await consumer.read_batch(TOPIC_ALERTS_V1, 1)
    incidents = await consumer.read_batch(TOPIC_INCIDENTS_V1, 5)
    actions = await consumer.read_batch(TOPIC_ACTIONS_V1, 2)

    all_received = sorted(
        alerts + incidents + actions,
        key=lambda item: item[0].occurred_at,
    )
    assert [ev for ev, _, _ in all_received] == chain

    # Verify trace_context, headers, and unbroken incident_id + causation_id lineage
    previous_id = "webhook-alert-99"
    for event, headers, recv_trace in all_received:
        assert recv_trace == trace
        assert event.incident_id == "inc-42"
        assert event.causation_id == previous_id
        assert headers["incident_id"] == "inc-42"
        assert headers["causation_id"] == previous_id
        assert headers["event_type"] == event.event_type
        assert headers["produced_by"] == event.produced_by
        previous_id = event.event_id
```

- [ ] **Step 2: Run ruff, mypy --strict, and full `libs/events` pytest**

Run:
```bash
cd libs/events && \
uv run ruff check . && \
uv run ruff format --check . && \
uv run mypy . --strict && \
uv run pytest --cov=. --cov-fail-under=80 -v
```
Expected: All tests pass with >= 80% coverage.

- [ ] **Step 3: Commit**

```bash
git add libs/events/tests/test_pubsub_stub.py
git commit -m "test(events): add stub publisher/consumer lineage test over InMemoryQueue"
```

---

### Task 4: Topic Docs (`docs/events.md`), ADR 0005 & CI Workflow Integration

**Files:**
- Create: `docs/events.md`
- Create: `docs/adr/0005-package-as-schema-registry.md`
- Modify: `.github/workflows/ci.yml:40-50`

**Interfaces:**
- Consumes: `libs/events` topics, models, envelope headers, and versioning policy from Tasks 1–3.
- Produces: `docs/events.md`, `docs/adr/0005-package-as-schema-registry.md`, CI matrix target `libs_events`.

- [ ] **Step 1: Create `docs/events.md`**

Create `docs/events.md`:
```markdown
# Event Bus Wire Contracts & Topic Conventions

All messages crossing the Incident Response Mesh bus are defined in `libs/events` (`events` workspace package) and wrapped inside the 1.3 `ports.types.Message` envelope.

## Topic Naming Convention

Topics follow the pattern `mesh.<domain>.v<major>`:

| Topic | Events |
| :--- | :--- |
| `mesh.alerts.v1` | `AlertReceived` |
| `mesh.incidents.v1` | `IncidentCreated`, `IncidentTransitioned`, `EvidenceAttached`, `ApprovalRequested`, `ApprovalDecided` |
| `mesh.actions.v1` | `ActionRequested`, `ActionResult` |

Producers should route via `events.topic_for_event(event)` rather than hardcoding topic strings.

## Envelope Integration (`ports.types.Message`)

`events.wrap(event, trace_context=..., idempotency_key=...)` maps every `MeshEvent` onto `ports.types.Message` without altering `libs/ports`:

- `payload`: Canonical JSON-compatible dictionary of the event (UTC ISO-8601 `Z` timestamps).
- `idempotency_key`: Defaults to `event.event_id`.
- `schema_version`: Mirrors `event.schema_version` (e.g., `"1.0"`). `unwrap()` rejects envelope/payload mismatches with `SchemaVersionMismatchError`.
- `trace_context`: W3C trace context propagation map (reserved for 8.1 tracing).
- `headers`: Mirrors reserved routing/observability fields (`event_type`, `produced_by`, `occurred_at`, `incident_id`, `causation_id`).

## Causal Lineage

Every event — including root `AlertReceived` — carries required non-empty:
- `incident_id`: Ties all events for one incident together.
- `causation_id`: The `event_id` of the immediately preceding event that triggered this event (or external alert/webhook ID for root `AlertReceived`).

## Versioning & Upcasting Policy

- Each event type carries a `schema_version` (`"<major>.<minor>"`).
- **Additive within a major (`1.0` → `1.1`):** Only add optional fields with defaults. Wire models use `extra="ignore"` so older consumers safely tolerate unknown fields.
- **Breaking across majors (`1.0` → `2.0`):** Bump the major version and register an upcaster `(event_type, "1.0") -> ("2.0", fn)` in `UpcasterRegistry` so historical messages and golden fixtures continue to deserialize into the latest model.
- **Golden fixtures & CI compat gate:** Every production event type has a canonical JSON golden fixture under `libs/events/tests/fixtures/v1/`. CI deserializes all historical fixtures and asserts byte-identical canonical round-trip on every PR — changing an existing field's type fails CI immediately.
```

- [ ] **Step 2: Create `docs/adr/0005-package-as-schema-registry.md`**

Create `docs/adr/0005-package-as-schema-registry.md`:
```markdown
# 5. Versioned Python Package + Golden Fixtures as Schema Registry

Date: 2026-11-29

## Status

Accepted

## Context

Event-driven systems must prevent producers and consumers from drifting out of sync as event schemas evolve. One common approach is deploying an external Schema Registry service (such as Confluent Schema Registry or Apicurio) alongside the message broker to store Avro/Protobuf/JSON Schema definitions and enforce compatibility checks at publish time.

However, the Incident Response Mesh is a Python monorepo (`libs/*`, `services/*`, `agents/*`) targeting a lightweight local/k3d operational footprint with zero external runtime control-plane dependencies beyond Postgres and Redis.

## Decision

We will treat the **`libs/events` workspace package, its committed golden fixtures (`libs/events/tests/fixtures/`), and CI compatibility tests** as our schema registry rather than deploying a standalone Schema Registry service:

1. **Single Source of Truth:** All producers and consumers import wire models, topic routing (`topic_for_event`), and envelope helpers (`wrap`/`unwrap`) directly from `libs/events`.
2. **Additive Within Major + Upcasters Across Major:** Wire models use `extra="ignore"` for forward compatibility on read, and `UpcasterRegistry` chains dict-level migrations for major version bumps.
3. **CI Backwards-Compatibility Gate:** Historical golden fixtures are never modified in place for existing versions. CI deserializes every historical golden fixture through the current `libs/events` code path on every PR, failing immediately if an existing field is removed or changes type.

## Consequences

- **Positive:** Zero extra runtime infrastructure, zero network hop during serialization/deserialization, and fast deterministic local + CI compatibility testing.
- **Positive:** Schema changes are reviewed alongside code in the same PR and verified before merge.
- **Negative:** Assumes all mesh services are Python packages in this monorepo. If non-Python services or independently deployed external repositories join the bus later, we will revisit publishing JSON Schema artifacts or adopting a standalone registry.
```

- [ ] **Step 3: Add `libs_events` filter to `.github/workflows/ci.yml`**

In `.github/workflows/ci.yml`, under `detect-changes` → `filters:` immediately after `libs_domain:`:
```yaml
            libs_events:
              - 'libs/events/**'
              - 'libs/ports/**'
              - 'libs/domain/**'
              - 'pyproject.toml'
              - 'uv.lock'
```

- [ ] **Step 4: Validate CI YAML, run full `libs/events` checks, and run `scripts/security-audit.py`**

Run:
```bash
uv run python -c "import yaml; data = yaml.safe_load(open('.github/workflows/ci.yml')); assert 'libs_events' in data['jobs']['detect-changes']['steps'][1]['with']['filters']; print('ci.yml valid')" && \
(cd libs/events && uv sync --all-extras && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80 -v) && \
uv run scripts/security-audit.py
```
Expected: `ci.yml valid`, `libs/events` passes ruff/format/mypy/pytest >= 80% coverage, and `security-audit.py` exits `0` with 0 vulnerabilities.

- [ ] **Step 5: Commit**

```bash
git add docs/events.md docs/adr/0005-package-as-schema-registry.md .github/workflows/ci.yml
git commit -m "docs(events): add topic conventions, ADR 0005, and CI libs_events matrix"
```
