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
