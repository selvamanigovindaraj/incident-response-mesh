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
