# 5. Versioned Python Package + Golden Fixtures as Schema Registry

Date: 2026-11-29

## Status

Accepted

## Context

Event-driven systems must prevent producers and consumers from drifting out of sync as event schemas evolve. One common approach is deploying an external Schema Registry service (such as Confluent Schema Registry or Apicurio) alongside the message broker to store Avro/Protobuf/JSON Schema definitions and enforce compatibility checks at publish time.

However, the Incident Response Mesh is a Python monorepo (`libs/*`, `services/*`, `agents/*`) targeting a lightweight local/k3d operational footprint with zero external runtime control-plane dependencies beyond Postgres and Redis.

## Decision

We will treat the **`libs/events` workspace package, its committed golden fixtures (`libs/events/tests/fixtures/`), and CI compatibility tests** as our schema registry rather than deploying a standalone Schema Registry service:

1. **Single Source of Truth:** All producers and consumers import wire models, topic routing (`topic_for_event`), and envelope helpers (`wrap`/`unwrap`) directly from `libs/events`.
2. **Additive Within Major + Upcasters Across Major:** Wire models use `extra="ignore"` for forward compatibility on read, and `UpcasterRegistry` chains dict-level migrations for major version bumps.
3. **CI Backwards-Compatibility Gate:** Historical golden fixtures are never modified in place for existing versions. CI deserializes every historical golden fixture through the current `libs/events` code path on every PR, failing immediately if an existing field is removed or changes type.

## Consequences

- **Positive:** Zero extra runtime infrastructure, zero network hop during serialization/deserialization, and fast deterministic local + CI compatibility testing.
- **Positive:** Schema changes are reviewed alongside code in the same PR and verified before merge.
- **Negative:** Assumes all mesh services are Python packages in this monorepo. If non-Python services or independently deployed external repositories join the bus later, we will revisit publishing JSON Schema artifacts or adopting a standalone registry.
