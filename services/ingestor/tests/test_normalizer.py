from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from domain import Severity, SourceAlert, compute_fingerprint
from pydantic import ValidationError

from ingestor.normalizer import (
    extract_namespace,
    extract_service,
    map_severity,
    normalize_alert,
)
from ingestor.schemas import AlertmanagerAlert, AlertmanagerWebhookPayload

FIXTURE_PATH = (
    Path(__file__).resolve().parents[2]
    / "scenario-runner"
    / "tests"
    / "fixtures"
    / "alerts"
    / "KubeDeploymentReplicasMismatch.json"
)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("critical", Severity.SEV1),
        ("CRITICAL", Severity.SEV1),
        (" sev1 ", Severity.SEV1),
        ("p1", Severity.SEV1),
        ("emergency", Severity.SEV1),
        ("fatal", Severity.SEV1),
        ("high", Severity.SEV2),
        ("error", Severity.SEV2),
        ("sev2", Severity.SEV2),
        ("p2", Severity.SEV2),
        ("warning", Severity.SEV3),
        ("warn", Severity.SEV3),
        ("medium", Severity.SEV3),
        ("sev3", Severity.SEV3),
        ("p3", Severity.SEV3),
        ("info", Severity.SEV4),
        ("informational", Severity.SEV4),
        ("low", Severity.SEV4),
        ("debug", Severity.SEV4),
        ("sev4", Severity.SEV4),
        ("p4", Severity.SEV4),
        (None, Severity.SEV3),
        ("", Severity.SEV3),
        ("unknown-tier", Severity.SEV3),
    ],
)
def test_map_severity(raw: str | None, expected: Severity) -> None:
    assert map_severity(raw) == expected


def test_extract_service_workload_first_priority() -> None:
    # deployment wins over kube-state-metrics service label
    assert (
        extract_service(
            {
                "deployment": "frontend-proxy",
                "container": "kube-state-metrics",
                "service": "prometheus-kube-state-metrics",
            }
        )
        == "frontend-proxy"
    )
    # container wins over kube-state-metrics service label when deployment absent
    assert (
        extract_service(
            {
                "container": "fraud-detection",
                "pod": "fraud-detection-96d6ddb57-sw7hp",
                "service": "prometheus-kube-state-metrics",
            }
        )
        == "fraud-detection"
    )
    assert extract_service({"statefulset": "redis"}) == "redis"
    assert extract_service({"daemonset": "node-exporter"}) == "node-exporter"
    assert extract_service({"app": "checkout"}) == "checkout"
    assert extract_service({"app_kubernetes_io_name": "payment"}) == "payment"
    assert extract_service({"service": "cart"}) == "cart"
    assert extract_service({"pod": "worker-0"}) == "worker-0"
    assert extract_service({"job": "scrape-job"}) == "scrape-job"
    assert extract_service({}) == "unknown"


def test_extract_namespace_fallback_order() -> None:
    assert (
        extract_namespace({"namespace": "victim"}, {"namespace": "common"}, {})
        == "victim"
    )
    assert (
        extract_namespace({}, {"namespace": "common"}, {"namespace": "grp"}) == "common"
    )
    assert extract_namespace({}, {}, {"namespace": "grp"}) == "grp"
    assert extract_namespace({}, {}, {}) == "default"


def test_schema_rejects_missing_alertname_and_naive_starts_at() -> None:
    with pytest.raises(ValidationError):
        AlertmanagerWebhookPayload.model_validate(
            {
                "alerts": [
                    {
                        "status": "firing",
                        "labels": {"namespace": "victim"},
                        "startsAt": "2026-09-02T04:04:19.608Z",
                    }
                ]
            }
        )

    with pytest.raises(ValidationError):
        AlertmanagerWebhookPayload.model_validate(
            {
                "alerts": [
                    {
                        "status": "firing",
                        "labels": {"alertname": "TestAlert"},
                        "startsAt": "2026-09-02T04:04:19.608",
                    }
                ]
            }
        )


def test_schema_edge_cases_for_timestamps_and_mappings() -> None:
    offset_tz = timezone(timedelta(hours=2))
    payload = AlertmanagerWebhookPayload.model_validate(
        {
            "commonLabels": {"alertname": "CommonAlert"},
            "alerts": [
                {
                    "status": "firing",
                    "labels": {"namespace": "victim"},
                    "startsAt": datetime(2026, 9, 2, 6, 4, 19, tzinfo=offset_tz),
                    "endsAt": None,
                }
            ],
        }
    )
    assert payload.alerts[0].startsAt == datetime(2026, 9, 2, 4, 4, 19, tzinfo=UTC)
    assert payload.alerts[0].endsAt is None

    # Non-string mapping value rejected
    with pytest.raises(ValidationError):
        AlertmanagerWebhookPayload.model_validate(
            {
                "alerts": [
                    {
                        "status": "firing",
                        "labels": {"alertname": "BadLabel", "count": 3},
                        "startsAt": "2026-09-02T04:04:19Z",
                    }
                ]
            }
        )

    # Non-dict mapping rejected
    with pytest.raises(ValidationError):
        AlertmanagerWebhookPayload.model_validate(
            {
                "alerts": [
                    {
                        "status": "firing",
                        "labels": ["alertname"],
                        "startsAt": "2026-09-02T04:04:19Z",
                    }
                ]
            }
        )

    # Naive endsAt rejected
    with pytest.raises(ValidationError):
        AlertmanagerWebhookPayload.model_validate(
            {
                "alerts": [
                    {
                        "status": "firing",
                        "labels": {"alertname": "NaiveEnd"},
                        "startsAt": "2026-09-02T04:04:19Z",
                        "endsAt": "2026-09-02T04:10:00",
                    }
                ]
            }
        )

    # Non-timestamp startsAt type rejected
    with pytest.raises(ValidationError):
        AlertmanagerWebhookPayload.model_validate(
            {
                "alerts": [
                    {
                        "status": "firing",
                        "labels": {"alertname": "BadStartType"},
                        "startsAt": 12345,
                    }
                ]
            }
        )


def test_normalize_03_fixture_matches_21_fingerprint_and_contract() -> None:
    raw = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    payload = AlertmanagerWebhookPayload.model_validate(raw)
    assert len(payload.alerts) == 2

    received_at = datetime(2026, 9, 2, 4, 5, 0, tzinfo=UTC)
    ev1, key1 = normalize_alert(
        payload.alerts[0],
        common_labels=payload.commonLabels,
        common_annotations=payload.commonAnnotations,
        group_labels=payload.groupLabels,
        group_key=payload.groupKey,
        received_at=received_at,
        service_name="ingestor",
    )
    ev2, key2 = normalize_alert(
        payload.alerts[1],
        common_labels=payload.commonLabels,
        common_annotations=payload.commonAnnotations,
        group_labels=payload.groupLabels,
        group_key=payload.groupKey,
        received_at=received_at,
        service_name="ingestor",
    )

    assert ev1.alertname == "KubeDeploymentReplicasMismatch"
    assert ev1.namespace == "victim"
    assert ev1.service == "frontend-proxy"
    assert ev1.severity == Severity.SEV3
    expected_fp1 = compute_fingerprint(
        SourceAlert(
            alertname="KubeDeploymentReplicasMismatch",
            namespace="victim",
            service="frontend-proxy",
            fired_at=ev1.fired_at,
        )
    )
    assert ev1.fingerprint == expected_fp1
    assert key1 == f"{expected_fp1}:2026-09-02T04:04:19.608000Z"
    assert ev1.incident_id == f"unassigned:{expected_fp1}"
    assert (
        ev1.causation_id == "alertmanager:e7beca39d528f232:2026-09-02T04:04:19.608000Z"
    )
    assert ev1.produced_by == "ingestor"

    assert ev2.alertname == "KubePodCrashLooping"
    assert ev2.namespace == "victim"
    assert ev2.service == "fraud-detection"
    assert ev2.severity == Severity.SEV1
    expected_fp2 = compute_fingerprint(
        SourceAlert(
            alertname="KubePodCrashLooping",
            namespace="victim",
            service="fraud-detection",
            fired_at=ev2.fired_at,
        )
    )
    assert ev2.fingerprint == expected_fp2
    assert key2 == f"{expected_fp2}:2026-09-02T03:59:19.608000Z"
    assert ev2.incident_id == f"unassigned:{expected_fp2}"
    assert (
        ev2.causation_id == "alertmanager:4b41d24a6192f1e0:2026-09-02T03:59:19.608000Z"
    )

    # Re-normalizing the exact same alert produces identical event_id and idempotency_key
    ev1_dup, key1_dup = normalize_alert(
        payload.alerts[0],
        common_labels=payload.commonLabels,
        common_annotations=payload.commonAnnotations,
        group_labels=payload.groupLabels,
        group_key=payload.groupKey,
        received_at=received_at,
        service_name="ingestor",
    )
    assert ev1_dup.event_id == ev1.event_id
    assert key1_dup == key1


def test_normalize_causation_id_fallback_and_annotation_precedence() -> None:
    alert = AlertmanagerAlert(
        status="firing",
        labels={"alertname": "HighLatency", "app": "checkout", "severity": "high"},
        annotations={"summary": "alert-level"},
        startsAt=datetime(2026, 9, 2, 4, 4, 19, tzinfo=UTC),
        fingerprint=None,
    )
    received_at = datetime(2026, 9, 2, 4, 5, 0, tzinfo=UTC)

    ev_group, _ = normalize_alert(
        alert,
        common_labels={"namespace": "shop"},
        common_annotations={"summary": "common-level", "runbook": "https://runbook"},
        group_labels={},
        group_key="grp-key-1",
        received_at=received_at,
    )
    assert ev_group.causation_id == "alertmanager:grp-key-1:2026-09-02T04:04:19Z"
    assert ev_group.annotations["summary"] == "alert-level"
    assert ev_group.annotations["runbook"] == "https://runbook"
    assert ev_group.severity == Severity.SEV2

    ev_fp, _ = normalize_alert(
        alert,
        common_labels={"namespace": "shop"},
        common_annotations={},
        group_labels={},
        group_key="   ",
        received_at=received_at,
    )
    assert (
        ev_fp.causation_id == f"alertmanager:{ev_fp.fingerprint}:2026-09-02T04:04:19Z"
    )
