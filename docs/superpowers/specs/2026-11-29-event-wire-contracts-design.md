# Event Bus Wire Contracts Design (`libs/events`)

**Date:** 2026-11-29
**Branch:** `feature/event-wire-contracts`
**Status:** Draft for Review

## Overview

Defines the versioned wire contracts for all messages crossing the Incident Response Mesh event bus in a new workspace package (`libs/events`). Every producer and consumer imports typed event models, topic constants, envelope helpers, canonical JSON serialization, and upcasters from `libs/events` as the single source of truth.

### Goals

1. Provide strongly typed, frozen Pydantic v2 wire models for all 8 mesh events (`AlertReceived`, `IncidentCreated`, `IncidentTransitioned`, `EvidenceAttached`, `ActionRequested`, `ActionResult`, `ApprovalRequested`, `ApprovalDecided`).
2. Integrate cleanly with the 1.3 `ports.types.Message` envelope without modifying `libs/ports` (zero churn to existing 1.3/1.4/1.5 contract tests).
3. Enforce a day-one schema evolution policy: semver `schema_version` (`"1.0"`, `"2.0"`), additive-only within a major, unknown fields tolerated on read (`extra="ignore"`), and a chained `UpcasterRegistry` with a worked v1→v2 example.
4. Guarantee byte-identical canonical JSON serialization and backwards compatibility via committed golden fixtures per event type tested in CI.
5. Enforce universal causal lineage: every event carries non-empty `incident_id` and `causation_id`.

### Out of Scope

- Standalone schema registry service (Confluent/Apicurio) — `libs/events` + golden fixtures + CI compat tests act as the registry (documented in ADR 0005).
- Transport broker configuration (Redis Streams / Kafka adapters live in `libs/adapters`).

---

## Architecture & Package Layout

### Workspace Dependency Graph

Strictly acyclic, zero runtime IO:

```text
domain (pydantic only) ──┐
ports  (pydantic only) ──┼──► events  (dev-depends on ports-testing, tzdata)
```

### Package Layout

Auto-discovered by the root `pyproject.toml` workspace glob (`libs/*`):

```text
libs/events/
  pyproject.toml          # package name `events`; runtime: pydantic>=2.0.0, ports, domain; dev: ports-testing, pytest, pytest-asyncio, pytest-cov, ruff, mypy, tzdata
  README.md
  events/
    __init__.py           # public API re-exports
    py.typed
    models.py             # MeshEvent base + 8 concrete v1 wire event models + FrozenStrMapping
    topics.py             # Topic constants + EVENT_TOPICS mapping + topic_for_event()
    upcasting.py          # UpcasterRegistry, EventRegistry, DEFAULT_REGISTRY, DEFAULT_UPCASTERS, worked ExampleMigratedEvent (v1→v2)
    serialization.py      # canonical JSON encode/decode, wrap()/unwrap() for ports.types.Message, typed errors
  tests/
    fixtures/
      v1/
        alert_received.json
        incident_created.json
        incident_transitioned.json
        evidence_attached.json
        action_requested.json
        action_result.json
        approval_requested.json
        approval_decided.json
        example_migrated_v1.json
    test_models.py        # validation, forward-compat unknown fields, immutability, lineage, naive datetime rejection
    test_golden_compat.py # byte-identical round-trip, fixture completeness, breaking field-type compat check
    test_upcasting.py     # worked v1→v2 example, multi-hop chain, cycle detection, error cases
    test_pubsub_stub.py   # stub publisher + consumer over InMemoryQueue verifying wrap/unwrap, trace_context, lineage, ack
docs/
  events.md               # topic naming convention, routing table, envelope headers, versioning & lineage policy
  adr/
    0005-package-as-schema-registry.md
```

---

## Wire Event Models (`libs/events/events/models.py`)

### Common Conventions

- All wire event models inherit from `MeshEvent(BaseModel)` with `ConfigDict(frozen=True, extra="ignore")`:
  - `frozen=True` ensures event instances are immutable.
  - `extra="ignore"` guarantees forward compatibility: older consumers tolerate unknown additive fields emitted by newer producers.
- All `datetime` fields MUST be timezone-aware (naive datetimes raise `ValidationError`) and serialize to UTC ISO-8601 ending in `Z` (e.g., `2026-11-29T10:00:00Z`).
- All string mappings (`labels`, `annotations`) use a defensive `MappingProxyType` (`FrozenStrMapping`, matching `libs/domain`) that serializes back to plain `dict[str, str]`.
- Integer fields use `StrictInt` and boolean fields use `StrictBool` so accidental type flips (`int ↔ str`, `int ↔ bool`, `bool ↔ str`) fail compatibility validation immediately instead of silently coercing.
- `schema_version` MUST match `^\d+\.\d+$` (e.g. `"1.0"`, `"2.0"`).

### Base Model: `MeshEvent`

```python
class MeshEvent(BaseModel):
    model_config = ConfigDict(frozen=True, extra="ignore")

    event_id: str
    event_type: str
    schema_version: str = "1.0"
    incident_id: str
    causation_id: str
    produced_by: str
    occurred_at: datetime
```

- `event_id`, `incident_id`, `causation_id`, and `produced_by` are required non-empty strings on **all** events.
- For root `AlertReceived` events, `incident_id` is the correlated/pre-allocated incident ID and `causation_id` is the external alert/webhook ID (or alert fingerprint/self ID).

### The 8 Concrete v1 Wire Events

| Event Class | `schema_version` | Topic | Payload Fields (in addition to `MeshEvent`) |
| :--- | :--- | :--- | :--- |
| `AlertReceived` | `"1.0"` | `mesh.alerts.v1` | `alertname: str`, `namespace: str`, `service: str`, `fingerprint: str`, `severity: Severity`, `fired_at: datetime`, `labels: FrozenStrMapping`, `annotations: FrozenStrMapping` |
| `IncidentCreated` | `"1.0"` | `mesh.incidents.v1` | `fingerprint: str`, `severity: Severity`, `initial_state: IncidentState = DETECTED`, `source_alert_count: StrictInt` (`>= 1`) |
| `IncidentTransitioned` | `"1.0"` | `mesh.incidents.v1` | `from_state: IncidentState`, `to_state: IncidentState`, `actor: str`, `reason: str \| None = None`, `lease_fence: StrictInt \| None = None` (`>= 1` when set) |
| `EvidenceAttached` | `"1.0"` | `mesh.incidents.v1` | `ref_id: str`, `kind: str`, `uri: str`, `summary: str = ""`, `collected_at: datetime` |
| `ActionRequested` | `"1.0"` | `mesh.actions.v1` | `action_id: str`, `plan_id: str`, `action: str`, `target_namespace: str`, `target_service: str`, `lease_fence: StrictInt` (`>= 1`) |
| `ActionResult` | `"1.0"` | `mesh.actions.v1` | `action_id: str`, `plan_id: str`, `succeeded: StrictBool`, `summary: str`, `output_ref: str \| None = None`, `error: str \| None = None` |
| `ApprovalRequested` | `"1.0"` | `mesh.incidents.v1` | `approval_id: str`, `plan_id: str`, `summary: str`, `actions: tuple[str, ...]` (non-empty), `requested_by: str` |
| `ApprovalDecided` | `"1.0"` | `mesh.incidents.v1` | `approval_id: str`, `plan_id: str`, `approved: StrictBool`, `decided_by: str`, `reason: str \| None = None` |

---

## Topic Naming Convention (`libs/events/events/topics.py`)

Pattern: `mesh.<domain>.v<major>`

- `TOPIC_ALERTS_V1 = "mesh.alerts.v1"` — `AlertReceived`
- `TOPIC_INCIDENTS_V1 = "mesh.incidents.v1"` — `IncidentCreated`, `IncidentTransitioned`, `EvidenceAttached`, `ApprovalRequested`, `ApprovalDecided`
- `TOPIC_ACTIONS_V1 = "mesh.actions.v1"` — `ActionRequested`, `ActionResult`

Helper `topic_for_event(event_or_type: MeshEvent | str) -> str` looks up the canonical topic in `EVENT_TOPICS: Mapping[str, str]` and raises `UnknownEventTypeError` for unregistered event types.

---

## Envelope Integration & Canonical Serialization (`libs/events/events/serialization.py`)

### Typed Error Hierarchy

```python
class EventError(Exception): ...
class UnknownEventTypeError(EventError): ...
class EventDeserializationError(EventError): ...
class SchemaVersionMismatchError(EventDeserializationError): ...
class UpcastCycleError(EventError): ...
```

### Canonical JSON

- `to_canonical_dict(event: MeshEvent) -> dict[str, Any]`: dumps `event` to JSON-compatible primitives with all `datetime` fields normalized to UTC ISO-8601 `Z` strings (via `dt.astimezone(UTC).isoformat().replace("+00:00", "Z")`).
- `dumps_canonical(event: MeshEvent) -> bytes`:
  ```python
  json.dumps(
      to_canonical_dict(event),
      sort_keys=True,
      separators=(",", ":"),
      ensure_ascii=False,
  ).encode("utf-8")
  ```
- `loads_event_dict(data: Mapping[str, Any], *, registry: EventRegistry = DEFAULT_REGISTRY, upcasters: UpcasterRegistry = DEFAULT_UPCASTERS) -> MeshEvent`:
  1. Verifies `event_type` (non-empty `str`) and `schema_version` (non-empty `str`) are present; raises `EventDeserializationError` otherwise.
  2. Runs `upcasted = upcasters.upcast(event_type, data)` on a copy of `data`.
  3. Resolves `model_cls = registry.get(event_type)` (raising `UnknownEventTypeError` if absent).
  4. Validates `model_cls.model_validate(upcasted)`.
- `loads_event(raw: bytes | str, *, registry: EventRegistry = DEFAULT_REGISTRY, upcasters: UpcasterRegistry = DEFAULT_UPCASTERS) -> MeshEvent`: parses JSON object (raising `EventDeserializationError` on invalid JSON or non-object JSON) and delegates to `loads_event_dict`.

### `ports.types.Message` Wrapping & Unwrapping

`ports.types.Message` remains untouched. Standard routing metadata is mirrored into `Message.headers` while full canonical event fields live in `Message.payload`:

- **`RESERVED_HEADERS`:** `frozenset({"event_type", "produced_by", "occurred_at", "incident_id", "causation_id"})`.
- **`wrap(event: MeshEvent, *, trace_context: Mapping[str, str] | None = None, idempotency_key: str | None = None, extra_headers: Mapping[str, str] | None = None) -> Message`:**
  - Rejects any key in `extra_headers` that collides with `RESERVED_HEADERS` (`ValueError`).
  - Builds `Message`:
    - `payload = to_canonical_dict(event)`
    - `idempotency_key = idempotency_key if idempotency_key is not None else event.event_id` (validated non-empty)
    - `schema_version = event.schema_version`
    - `trace_context = dict(trace_context or {})`
    - `headers = {**dict(extra_headers or {}), "event_type": event.event_type, "produced_by": event.produced_by, "occurred_at": format_utc_timestamp(event.occurred_at), "incident_id": event.incident_id, "causation_id": event.causation_id}`
- **`unwrap(msg: Message, *, registry: EventRegistry = DEFAULT_REGISTRY, upcasters: UpcasterRegistry = DEFAULT_UPCASTERS) -> MeshEvent`:**
  - Copies `msg.payload` into a dict.
  - If `"schema_version"` is present in payload and differs from `msg.schema_version`: raises `SchemaVersionMismatchError`.
  - If `"schema_version"` is absent from payload: injects `msg.schema_version`.
  - If `"event_type"` is present in both `msg.headers` and payload and they disagree: raises `EventDeserializationError`.
  - Delegates to `loads_event_dict(...)`.

---

## Versioning Policy & Upcaster Registry (`libs/events/events/upcasting.py`)

### Versioning Rules

1. Every event carries its own `schema_version` (`"<major>.<minor>"`).
2. **Within a major version (`1.0` → `1.1`):** additive-only (optional fields with defaults). Existing readers ignore unknown fields via `extra="ignore"`.
3. **Across major versions (`1.0` → `2.0`):** breaking renames/splits require bumping `schema_version` AND registering an upcaster `(event_type, "1.0") -> ("2.0", fn)` in `UpcasterRegistry` so historical messages and golden fixtures continue to deserialize into the current model.

### `EventRegistry` & `UpcasterRegistry`

- **`EventRegistry`:**
  - `register(event_type: str, model_cls: type[MeshEvent]) -> None` (rejects duplicates).
  - `get(event_type: str) -> type[MeshEvent]` (raises `UnknownEventTypeError`).
  - `event_types() -> frozenset[str]`.
  - `copy() -> EventRegistry` (shallow copy for isolated tests / worked examples).
- **`UpcasterRegistry`:**
  - `register(event_type: str, from_version: str, to_version: str, fn: Callable[[dict[str, Any]], dict[str, Any]]) -> None` (rejects duplicate `(event_type, from_version)` or `from_version == to_version`).
  - `upcast(event_type: str, payload: Mapping[str, Any]) -> dict[str, Any]`: iteratively applies registered upcasters starting from `payload["schema_version"]`, stamping `schema_version = to_version` after each hop, raising `UpcastCycleError` if a version is revisited.
  - `copy() -> UpcasterRegistry`.
- **`DEFAULT_REGISTRY`:** pre-populated with all 8 production v1 event classes.
- **`DEFAULT_UPCASTERS`:** empty at v1 (all 8 production events are `"1.0"`).

### Worked v1→v2 Example

Defined in `events/upcasting.py` (cleanly separated from `DEFAULT_REGISTRY` via `build_example_upcaster_registries() -> tuple[EventRegistry, UpcasterRegistry]`):

- `ExampleMigratedEvent(MeshEvent)` at `schema_version: Literal["2.0"] = "2.0"` with fields `title: str` and `severity_score: StrictInt` (`1 <= severity_score <= 100`).
- Upcaster `upcast_example_v1_to_v2(payload)`: migrates v1's `"summary"` → `"title"` (removing `"summary"`) and defaults `"severity_score"` to `50` when absent.
- Committed v1 golden fixture `tests/fixtures/v1/example_migrated_v1.json` (`schema_version: "1.0"`, `"summary": "db latency spike"`) deserializes cleanly into `ExampleMigratedEvent` with `schema_version == "2.0"`, `title == "db latency spike"`, `severity_score == 50`.

---

## Documentation, ADR & CI

- **`docs/events.md`:** Topic naming convention (`mesh.alerts.v1`, `mesh.incidents.v1`, `mesh.actions.v1`), event-to-topic table, `ports.types.Message` envelope mapping, versioning/upcasting policy, and `incident_id`/`causation_id` lineage rules.
- **`docs/adr/0005-package-as-schema-registry.md`:** Records the decision to use `libs/events` + committed golden fixtures + CI compat tests as the schema registry rather than deploying a dedicated Schema Registry service (Confluent/Apicurio), including trade-offs and when to revisit (polyglot consumers outside Python).
- **`.github/workflows/ci.yml`:** Adds `libs_events` to `detect-changes` watching `libs/events/**`, `libs/ports/**`, `libs/domain/**`, `pyproject.toml`, `uv.lock`, running `ruff check`, `ruff format --check`, `mypy --strict`, and `pytest --cov=. --cov-fail-under=80` (enforcing golden-fixture compatibility on every PR).

---

## Testing & Acceptance Criteria Mapping

| Acceptance Criterion | Verification Method |
| :--- | :--- |
| Golden fixtures round-trip byte-identical (canonical serialization test) | `test_golden_compat.py` loads all 8 `tests/fixtures/v1/*.json` files via `loads_event()` and asserts `dumps_canonical(event) == raw_bytes`, plus asserts every event in `DEFAULT_REGISTRY` has a golden fixture. |
| Upcaster example: v1 fixture deserializes through v2 code path correctly | `test_upcasting.py` deserializes `tests/fixtures/v1/example_migrated_v1.json` through `loads_event` and `unwrap` with `build_example_upcaster_registries()`, asserting `ExampleMigratedEvent` (`schema_version == "2.0"`, `title`, `severity_score == 50`), plus multi-hop and cycle tests. |
| Unknown fields tolerated on read (forward compat test) | `test_models.py` injects unknown top-level fields into every golden fixture payload and asserts `loads_event()` succeeds cleanly without raising. |
| Every event carries `incident_id` + `causation_id` — lineage test | `test_models.py` validates non-empty `incident_id`/`causation_id` on all 8 event classes; `test_pubsub_stub.py` verifies a full 8-event causal lineage chain across topics. |
| CI check: changing an existing field type in an event fails a compat test | `test_golden_compat.py` runs in CI (`libs_events` matrix job) deserializing all historical golden fixtures, and includes an explicit test proving that altering an existing field's type on a model subclass fails golden fixture deserialization (`ValidationError`). |
| DoD: Events package consumed by a stub publisher/consumer test | `test_pubsub_stub.py` publishes all 8 events via `wrap()` into `InMemoryQueue` (`ports.interfaces.Queue`) on `topic_for_event(event)`, consumes via `unwrap()`, verifies `trace_context`, `idempotency_key`, routing headers, lineage, and `ack()`. |
