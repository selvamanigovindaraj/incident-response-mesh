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
