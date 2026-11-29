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
    wrap,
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
    raw_bytes = fixture_path.read_bytes()
    assert not raw_bytes.endswith((b"\n", b"\r"))
    event = loads_event(raw_bytes)
    assert dumps_canonical(event) == raw_bytes
    assert bool(event.incident_id.strip())
    assert bool(event.causation_id.strip())


@pytest.mark.parametrize("fixture_path", _PRODUCTION_FIXTURES, ids=lambda p: p.name)
def test_golden_fixture_wrap_unwrap_round_trip(fixture_path: Path) -> None:
    raw_bytes = fixture_path.read_bytes()
    event = loads_event(raw_bytes)
    envelope = wrap(event)
    unwrapped = unwrap(envelope)
    assert unwrapped == event
    assert dumps_canonical(unwrapped) == raw_bytes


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
    raw = (_V1_FIXTURES_DIR / "example_migrated_v1.json").read_bytes()
    assert not raw.endswith((b"\n", b"\r"))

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

    # Simulate an accidental breaking type change on ActionResult.succeeded (bool -> str)
    class _BrokenActionResult(ActionResult):
        succeeded: str  # type: ignore[assignment]

    broken_action_registry = EventRegistry({"ActionResult": _BrokenActionResult})
    raw_action_result = (_V1_FIXTURES_DIR / "action_result.json").read_bytes()
    with pytest.raises(ValidationError):
        loads_event(raw_action_result, registry=broken_action_registry)
