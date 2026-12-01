from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from events import AlertReceived, MeshEvent

from worker.dlq import REPLAY_HEADER_PREFIXES


def sanitize_incident_id(incident_id: str) -> str:
    """Sanitize incident_id for LangGraph thread IDs (replace ':' with '-')."""
    sanitized = incident_id.strip().replace(":", "-")
    if not sanitized:
        raise ValueError("incident_id must be a non-empty string")
    return sanitized


@dataclass(frozen=True)
class RoutedEvent:
    """Resolved graph routing target and initial input state for a MeshEvent."""

    incident_id: str
    graph_name: str
    input_state: dict[str, Any]


def _build_incident_summary(event: MeshEvent) -> str:
    if isinstance(event, AlertReceived):
        return (
            f"{event.alertname} ({event.severity}) on {event.namespace}/{event.service}"
        )
    return f"{event.event_type} for {event.incident_id}"


class EventRouter:
    """Routes incoming MeshEvents to configured LangGraph graph names."""

    def __init__(self, routes: Mapping[str, str]) -> None:
        self._routes: dict[str, str] = {
            k.strip(): v.strip() for k, v in routes.items() if k.strip() and v.strip()
        }

    @property
    def routes(self) -> Mapping[str, str]:
        return self._routes

    def route(
        self,
        event: MeshEvent,
        headers: Mapping[str, str] | None = None,
    ) -> RoutedEvent | None:
        graph_name = self._routes.get(event.event_type)
        if graph_name is None:
            return None

        incident_id = sanitize_incident_id(event.incident_id)
        input_state: dict[str, Any] = {
            "event_id": event.event_id,
            "event_type": event.event_type,
            "incident_id": incident_id,
            "raw_incident_id": event.incident_id,
            "causation_id": event.causation_id,
            "produced_by": event.produced_by,
            "occurred_at": event.occurred_at.isoformat(),
            "incident_summary": _build_incident_summary(event),
        }
        if isinstance(event, AlertReceived):
            input_state.update(
                {
                    "alertname": event.alertname,
                    "namespace": event.namespace,
                    "service": event.service,
                    "fingerprint": event.fingerprint,
                    "severity": str(event.severity),
                }
            )
        if headers:
            replay_provenance = {
                k: str(v)
                for k, v in headers.items()
                if k.startswith(REPLAY_HEADER_PREFIXES)
            }
            if replay_provenance:
                input_state["replay_provenance"] = replay_provenance
        return RoutedEvent(
            incident_id=incident_id,
            graph_name=graph_name,
            input_state=input_state,
        )
