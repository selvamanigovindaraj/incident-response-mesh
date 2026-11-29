# 6. LangGraph Checkpointing Strategy (Roadmap ADR-003)

Date: 2026-11-29

## Status

Accepted

## Context

Every agent in Phase 5 (`triage`, `diagnose`, `remediate`) executes multi-step LangGraph workflows that must survive worker restarts and pause cleanly for human-in-the-loop approvals (milestone 5.5) without re-running completed tool calls or LLM steps. Per ADR-0004, PostgreSQL 16 (`irm_db`) already provisions a dedicated `checkpoint` schema alongside `audit` and `memory`.

We need explicit, durable conventions for checkpoint granularity, thread-id addressing, schema lifecycle ownership, and checkpoint retention before building Phase 5 agents.

## Decision

1. **Per-Node Checkpointing via `AsyncPostgresSaver`:**
   - All agent graphs compile with `langgraph-checkpoint-postgres`'s `AsyncPostgresSaver` backed by an `AsyncConnectionPool` configured with `autocommit=True`, `prepare_threshold=0`, and `options="-c search_path=checkpoint,public"`.
   - LangGraph commits a checkpoint at every superstep (node boundary), ensuring completed nodes do not re-execute on crash/restart resume and `interrupt()` pauses persist their pending payload durably.

2. **Thread-ID Convention (`incident:{incident_id}:{graph_name}`):**
   - Each `(incident_id, graph_name)` pair maps deterministically to thread ID `incident:{incident_id}:{graph_name}` via `runtime.make_thread_id()`.
   - Isolating threads by both incident and graph lets multiple independent agent graphs run for the same incident without colliding state channels, while making crash and approval resumption deterministic from `(incident_id, graph_name)`.

3. **Alembic-Managed Schema Ownership (No Runtime Auto-Create):**
   - `libs/db/migrations/versions/0002_langgraph_checkpoints.py` explicitly creates `checkpoint.checkpoint_migrations`, `checkpoint.checkpoints`, `checkpoint.checkpoint_blobs`, and `checkpoint.checkpoint_writes` plus all indexes.
   - `GraphRunner` **never** invokes `await saver.setup()` at runtime. A CI schema-drift test asserts that the migrated `checkpoint` schema matches the installed `langgraph-checkpoint-postgres` `MIGRATIONS` list.

4. **Retention Policy (Keep All for Now; TTL as Future Work):**
   - All checkpoint rows are retained indefinitely during POC/MVP phases. At early incident volumes the storage footprint is negligible, and full checkpoint history is directly valuable for replay, audit, and milestone 10.1 failure-recovery debugging.
   - **Future work:** Once production incident volume warrants pruning, add a scheduled retention job (or monthly range partitioning on `checkpoint.checkpoints`) deleting checkpoints older than 30–90 days for incidents in terminal states (`RESOLVED`, `ABANDONED`).

## Consequences

- **Positive:** Deterministic crash recovery and approval `interrupt()`/`Command(resume=...)` across worker restarts.
- **Positive:** Clean DDL audit trail via Alembic and zero DDL privileges required by runtime pods.
- **Negative:** Indefinite retention will grow `checkpoint.checkpoint_blobs` over time until TTL pruning is scheduled in a future hardening milestone.
- **Negative:** Upgrading `langgraph-checkpoint-postgres` requires checking the CI schema-drift test and authoring a follow-up Alembic migration if upstream adds new DDL.
