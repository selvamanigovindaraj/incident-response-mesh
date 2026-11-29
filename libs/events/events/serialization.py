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
