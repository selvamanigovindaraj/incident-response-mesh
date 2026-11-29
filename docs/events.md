# Event Bus Wire Contracts & Topic Conventions

All messages crossing the Incident Response Mesh bus are defined in `libs/events` (`events` workspace package) and wrapped inside the 1.3 `ports.types.Message` envelope.

## Topic Naming Convention

Topics follow the pattern `mesh.<domain>.v<major>`:

| Topic | Events |
| :--- | :--- |
| `mesh.alerts.v1` | `AlertReceived` |
| `mesh.incidents.v1` | `IncidentCreated`, `IncidentTransitioned`, `EvidenceAttached`, `ApprovalRequested`, `ApprovalDecided` |
| `mesh.actions.v1` | `ActionRequested`, `ActionResult` |

Producers should route via `events.topic_for_event(event)` rather than hardcoding topic strings.

## Envelope Integration (`ports.types.Message`)

`events.wrap(event, trace_context=..., idempotency_key=...)` maps every `MeshEvent` onto `ports.types.Message` without altering `libs/ports`:

- `payload`: Canonical JSON-compatible dictionary of the event (UTC ISO-8601 `Z` timestamps).
- `idempotency_key`: Defaults to `event.event_id`.
- `schema_version`: Mirrors `event.schema_version` (e.g., `"1.0"`). `unwrap()` rejects envelope/payload mismatches with `SchemaVersionMismatchError`.
- `trace_context`: W3C trace context propagation map (reserved for 8.1 tracing).
- `headers`: Mirrors reserved routing/observability fields (`event_type`, `produced_by`, `occurred_at`, `incident_id`, `causation_id`).

## Causal Lineage

Every event — including root `AlertReceived` — carries required non-empty:
- `incident_id`: Ties all events for one incident together.
- `causation_id`: The `event_id` of the immediately preceding event that triggered this event (or external alert/webhook ID for root `AlertReceived`).

## Versioning & Upcasting Policy

- Each event type carries a `schema_version` (`"<major>.<minor>"`).
- **Additive within a major (`1.0` → `1.1`):** Only add optional fields with defaults. Wire models use `extra="ignore"` so older consumers safely tolerate unknown fields.
- **Breaking across majors (`1.0` → `2.0`):** Bump the major version and register an upcaster `(event_type, "1.0") -> ("2.0", fn)` in `UpcasterRegistry` so historical messages and golden fixtures continue to deserialize into the latest model.
- **Golden fixtures & CI compat gate:** Every production event type has a canonical JSON golden fixture under `libs/events/tests/fixtures/v1/`. CI deserializes all historical fixtures and asserts byte-identical canonical round-trip on every PR — changing an existing field's type fails CI immediately.
