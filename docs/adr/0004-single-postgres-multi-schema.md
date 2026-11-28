# 4. Single Postgres Instance with Multi-Schema Logical Isolation

Date: 2026-11-28

## Status

Accepted

## Context

The Incident Response Mesh requires PostgreSQL for three distinct stateful concerns:

1. **`audit`:** Append-only, tamper-evident audit log (`PgAuditSink`, table `audit.audit_events`).
2. **`checkpoint`:** Durable LangGraph workflow checkpoints for agent execution state.
3. **`memory`:** Vector-indexed incident history via `pgvector` (deferred to 7.2).

We must choose between provisioning a separate PostgreSQL instance per concern versus operating a single PostgreSQL 16 (`pgvector`) instance with separate logical schemas (`audit`, `checkpoint`, `memory`).

## Decision

We will run **one PostgreSQL 16 (`pgvector`) instance** (`irm_db`) partitioned into three schemas — `audit`, `checkpoint`, and `memory` — managed by a single Alembic migration timeline in `libs/db`.

To preserve clear boundaries within the shared instance:

1. **Explicit Schema Qualification:** Adapters and queries reference schema-qualified tables (e.g., `audit.audit_events`) rather than relying on `public`.
2. **Table-Level Immutability:** `audit.audit_events` revokes `UPDATE` and `DELETE` privileges (`REVOKE UPDATE, DELETE ON TABLE audit.audit_events FROM public`), allowing future per-subsystem DB roles to enforce append-only access independently of application code.
3. **Config-Driven Split Path:** All services resolve DB credentials through `libs/config` (`AppSettings.postgres.dsn`). Splitting any subsystem onto its own Postgres instance later requires only adding a dedicated `SecretRef` field in `libs/config` — zero port protocol or adapter interface changes.

## Consequences

- **Positive:** Minimal memory/CPU footprint for local Docker Compose, CI, and 3-node local `k3d` clusters.
- **Positive:** Single backup/restore target, single `pgvector` extension install, and one Alembic migration command (`make db-migrate`).
- **Negative (Isolation Trade-off):** Shared CPU, memory, IOPS, and connection pool — a heavy `pgvector` similarity query in `memory` or a write burst in `checkpoint` can contend with `audit` inserts.
- **Negative (Blast Radius):** Single failure domain and shared superuser boundary; schema-level isolation is weaker than separate instances/clusters until dedicated per-schema DB roles or separate instances are introduced for production scale.
