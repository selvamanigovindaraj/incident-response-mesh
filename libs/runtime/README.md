# Reusable Agent Runtime (`libs/runtime`)

Shared LangGraph execution and durable PostgreSQL checkpointing runtime used by all Incident Response Mesh agents.

## Key Concepts

- **Thread-ID Convention:** `incident:{incident_id}:{graph_name}` (`runtime.make_thread_id`).
- **Config-Driven Graph Registry:** Maps graph names to compiled graph factories via `RuntimeSettings.graphs` (`RUNTIME__GRAPHS`) or programmatic `GraphRegistry.register()`.
- **Alembic-Managed Checkpoints:** Uses `AsyncPostgresSaver` over a dedicated `AsyncConnectionPool` with `search_path=checkpoint,public`. Runtime code never calls `saver.setup()`.
- **Structured Results:** Every `run()` / `resume()` returns a frozen `RunResult` with final state, per-node wall times, total & per-node token usage, interrupt payloads, and retryable/terminal error classification.

## Running the Toy Graph Demo

```bash
make deps-up
make db-migrate
cd libs/runtime
POSTGRES__DSN=POSTGRES_DSN POSTGRES_DSN=postgresql://irm_user:irm_password@localhost:5432/irm_db \
  uv run python examples/demo_toy_graph.py
```
