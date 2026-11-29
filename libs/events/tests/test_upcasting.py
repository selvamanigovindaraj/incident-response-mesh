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
