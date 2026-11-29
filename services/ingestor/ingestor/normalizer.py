from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from uuid import NAMESPACE_URL, uuid5

from domain import Severity, SourceAlert, compute_fingerprint
from events import AlertReceived, format_utc_timestamp

from ingestor.schemas import AlertmanagerAlert

_SEVERITY_MAP: dict[str, Severity] = {
    "critical": Severity.SEV1,
    "sev1": Severity.SEV1,
    "p1": Severity.SEV1,
    "emergency": Severity.SEV1,
    "fatal": Severity.SEV1,
    "high": Severity.SEV2,
    "error": Severity.SEV2,
    "sev2": Severity.SEV2,
    "p2": Severity.SEV2,
    "warning": Severity.SEV3,
    "warn": Severity.SEV3,
    "medium": Severity.SEV3,
    "sev3": Severity.SEV3,
    "p3": Severity.SEV3,
    "info": Severity.SEV4,
    "informational": Severity.SEV4,
    "low": Severity.SEV4,
    "debug": Severity.SEV4,
    "sev4": Severity.SEV4,
    "p4": Severity.SEV4,
}

_SERVICE_LABEL_PRIORITY: tuple[str, ...] = (
    "deployment",
    "statefulset",
    "daemonset",
    "app",
    "app_kubernetes_io_name",
    "container",
    "service",
    "pod",
    "job",
)


def map_severity(raw: str | None) -> Severity:
    """Map an Alertmanager severity label to canonical mesh Severity (defaults to SEV3)."""
    if raw is None:
        return Severity.SEV3
    return _SEVERITY_MAP.get(raw.strip().lower(), Severity.SEV3)


def extract_namespace(
    alert_labels: Mapping[str, str],
    common_labels: Mapping[str, str],
    group_labels: Mapping[str, str],
) -> str:
    """Extract normalized namespace from alert, common, or group labels (defaults to 'default')."""
    for source in (alert_labels, common_labels, group_labels):
        candidate = source.get("namespace", "").strip()
        if candidate:
            return candidate
    return "default"


def extract_service(labels: Mapping[str, str]) -> str:
    """Extract affected workload name using workload-first label priority."""
    for key in _SERVICE_LABEL_PRIORITY:
        candidate = labels.get(key, "").strip()
        if candidate:
            return candidate
    return "unknown"


def normalize_alert(
    alert: AlertmanagerAlert,
    *,
    common_labels: Mapping[str, str],
    common_annotations: Mapping[str, str],
    group_labels: Mapping[str, str],
    group_key: str | None,
    received_at: datetime,
    service_name: str = "ingestor",
) -> tuple[AlertReceived, str]:
    """Normalize a firing AlertmanagerAlert into an AlertReceived event and idempotency key."""
    merged_labels = {**common_labels, **alert.labels}
    merged_annotations = {**common_annotations, **alert.annotations}

    alertname = merged_labels["alertname"].strip()
    namespace = extract_namespace(alert.labels, common_labels, group_labels)
    service = extract_service(merged_labels)
    severity = map_severity(merged_labels.get("severity"))
    fired_at_utc = alert.startsAt.astimezone(UTC)

    source_alert = SourceAlert(
        alertname=alertname,
        namespace=namespace,
        service=service,
        fired_at=fired_at_utc,
        labels=merged_labels,
        annotations=merged_annotations,
    )
    fingerprint = compute_fingerprint(source_alert)
    fired_at_iso = format_utc_timestamp(fired_at_utc)
    idempotency_key = f"{fingerprint}:{fired_at_iso}"
    event_id = str(uuid5(NAMESPACE_URL, f"irm:alert-received:{idempotency_key}"))

    raw_am_fp = (alert.fingerprint or "").strip()
    raw_group_key = (group_key or "").strip()
    causation_source = raw_am_fp or raw_group_key or fingerprint
    causation_id = f"alertmanager:{causation_source}:{fired_at_iso}"

    event = AlertReceived(
        event_id=event_id,
        incident_id=f"unassigned:{fingerprint}",
        causation_id=causation_id,
        produced_by=service_name,
        occurred_at=received_at.astimezone(UTC),
        alertname=alertname,
        namespace=namespace,
        service=service,
        fingerprint=fingerprint,
        severity=severity,
        fired_at=fired_at_utc,
        labels=merged_labels,
        annotations=merged_annotations,
    )
    return event, idempotency_key
