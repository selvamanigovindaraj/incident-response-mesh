# Reusable Agent Runtime (`libs/runtime`) — Design Spec

**Date:** 2026-11-29  
**Branch:** `feature/agent-runtime`  
**Status:** Approved for planning

## 1. Purpose & Scope

`libs/runtime/` provides the shared LangGraph execution and durable checkpointing layer that every Phase 5 agent will ride on. It loads compiled LangGraph graphs from a config-driven registry, runs them against PostgreSQL using `langgraph-checkpoint-postgres` (`AsyncPostgresSaver`), captures per-node timings and token counts, classifies errors into retryable vs. terminal, supports LangGraph `interrupt()` / `Command(resume=...)` human-in-the-loop pauses, and resumes interrupted runs cleanly without re-executing completed nodes.

> **Risk Discipline:** This is the highest budget-risk milestone in the plan. Keep resume testing strictly to **one** happy-path crash/resume test here; deep crash, network partition, and chaos-grade recovery testing are explicitly deferred to milestone 10.1.

### In Scope
- New workspace package `libs/runtime/` (`runtime`):
  - `GraphRunner` wrapping LangGraph with `langgraph-checkpoint-postgres` (`AsyncPostgresSaver`) over a dedicated `AsyncConnectionPool` with `search_path=checkpoint,public`.
  - Config-driven `GraphRegistry` (`name -> compiled graph factory`) powered by `libs/config` (`RuntimeSettings.graphs`) plus programmatic `register()` for tests/code.
  - Thread-ID convention: `incident:{incident_id}:{graph_name}` — one checkpoint thread per incident per graph.
  - Structured frozen Pydantic `RunResult` with final state, per-node wall times, total & per-node token usage, interrupt payloads, and error taxonomy (`retryable` vs. `terminal`).
  - Interrupt/resume support via LangGraph `interrupt()` and `Command(resume=...)`.
  - Deterministic `FakeChatModel` (`BaseChatModel` subclass) for zero-API-call CI testing.
  - Toy 3-node graph (`gather -> analyze -> summarize`) and toy approval graph (`propose -> approval_gate -> finalize`), plus runnable demo script `libs/runtime/examples/demo_toy_graph.py`.
  - One happy-path resume test (kill/cancel Runner #1 after node 2 of a 3-node toy graph, restart Runner #2, assert completion with node 1 and node 2 executed exactly once).
- Alembic migration `0002_langgraph_checkpoints.py` in `libs/db/` creating LangGraph's 4 checkpointer tables inside the existing `checkpoint` schema (ADR-0004) — **never** auto-created via `saver.setup()` at runtime — plus a schema-drift test against `AsyncPostgresSaver.MIGRATIONS`.
- Surgical `RuntimeSettings` addition in `libs/config/` + `docs/config.md` sync.
- `docs/adr/0006-checkpointing-strategy.md` (roadmap ADR-003: per-node granularity, thread-id scheme, Alembic schema ownership, checkpoint retention policy).
- CI `libs_runtime` filter + Docker Compose Postgres startup/teardown in `.github/workflows/ci.yml`.

### Out of Scope
- Queue consumption (3.2), distributed leases (3.4), real Phase 5 agent graphs (P5), deep crash/partition chaos testing (10.1).
- Changes to `libs/ports` or `libs/events`.
- Checkpoint TTL background deletion jobs (retain all checkpoints for now; TTL pruning documented as future work in ADR-0006).

---

## 2. Architecture & Data Flow

```mermaid
flowchart LR
    CFG["libs/config\nRuntimeSettings.graphs"] --> REG["GraphRegistry\nname -> factory(checkpointer)"]
    REG --> RUN["GraphRunner\nthread_id = incident:{id}:{graph}"]
    CB["RunTelemetryCallback\nper-node timing + token usage"] --> RUN
    RUN -->|"ainvoke(input | None | Command(resume))"| LG["CompiledStateGraph"]
    LG -->|"AsyncPostgresSaver\n(never calls setup())"| PG[("Postgres 16\nschema: checkpoint\n(Alembic 0002)")]
    RUN --> RES["RunResult\nstatus, final_state, interrupts,\nnode_timings, token_usage, error"]
```

---

## 3. Core Runtime Design (`libs/runtime/`)

### 3.1 Package Layout

| File | Responsibility |
| :--- | :--- |
| `pyproject.toml` | Workspace package `runtime`; runtime deps `langgraph`, `langgraph-checkpoint-postgres`, `langchain-core`, `psycopg[binary]`, `psycopg-pool`, `pydantic>=2.0.0`, `config`, `ports`; dev deps `db`, `pytest`, `pytest-asyncio`, `pytest-cov`, `mypy`, `ruff`, `tzdata`. |
| `runtime/__init__.py` | Public exports (`GraphRunner`, `GraphRegistry`, `RunResult`, `RunStatus`, `ErrorKind`, `RunError`, `NodeTiming`, `NodeTokenUsage`, `TokenUsage`, `InterruptInfo`, `make_thread_id`, `RetryableRuntimeError`, `TerminalRuntimeError`, `GraphNotFoundError`, `InvalidGraphFactoryError`, `classify_error`, `FakeChatModel`). |
| `runtime/py.typed` | PEP 561 marker. |
| `runtime/models.py` | Frozen Pydantic v2 models (`RunResult`, `RunStatus`, `ErrorKind`, `RunError`, `NodeTiming`, `NodeTokenUsage`, `TokenUsage`, `InterruptInfo`) and `make_thread_id()`. |
| `runtime/errors.py` | Runtime exception hierarchy and `classify_error(exc) -> ErrorKind`. |
| `runtime/registry.py` | `GraphRegistry` (config-driven import loader + programmatic registration). |
| `runtime/callbacks.py` | `RunTelemetryCallback(AsyncCallbackHandler)` for per-node wall times, active node tracking, and token usage aggregation. |
| `runtime/runner.py` | `GraphRunner` async context manager (`from_settings`, `run`, `resume`, `get_state`). |
| `runtime/fake_llm.py` | Deterministic `FakeChatModel(BaseChatModel)` emitting real `usage_metadata`. |
| `runtime/examples/toy_graph.py` | 3-node toy graph (`build_toy_graph`, `make_toy_graph_factory`) and toy approval graph (`build_toy_approval_graph`, `make_toy_approval_graph_factory`). |
| `examples/demo_toy_graph.py` | Runnable end-to-end demo script showing config-driven run, Postgres checkpoints, and interrupt/resume. |

### 3.2 Thread-ID Scheme (`runtime/models.py`)
- `make_thread_id(incident_id: str, graph_name: str) -> str`:
  - Trims whitespace and rejects empty strings or strings containing `:` (`ValueError`).
  - Returns `f"incident:{incident_id}:{graph_name}"`.

### 3.3 Structured `RunResult` & Error Taxonomy (`runtime/models.py`, `runtime/errors.py`)
- `RunStatus(StrEnum)`: `COMPLETED = "completed"`, `INTERRUPTED = "interrupted"`, `FAILED = "failed"`.
- `ErrorKind(StrEnum)`: `RETRYABLE = "retryable"`, `TERMINAL = "terminal"`.
- `NodeTiming(BaseModel, frozen=True)`: `node_name: str`, `duration_ms: float`, `started_at: datetime`, `finished_at: datetime`.
- `NodeTokenUsage(BaseModel, frozen=True)`: `input_tokens: int = 0`, `output_tokens: int = 0`, `total_tokens: int = 0`.
- `TokenUsage(BaseModel, frozen=True)`: `input_tokens: int = 0`, `output_tokens: int = 0`, `total_tokens: int = 0`, `by_node: dict[str, NodeTokenUsage] = Field(default_factory=dict)`.
- `InterruptInfo(BaseModel, frozen=True)`: `interrupt_id: str | None = None`, `value: Any`, `resumable: bool = True`.
- `RunError(BaseModel, frozen=True)`: `kind: ErrorKind`, `error_type: str`, `message: str`, `node_name: str | None = None`.
- `RunResult(BaseModel, frozen=True)`:
  - `status: RunStatus`
  - `thread_id: str`
  - `incident_id: str`
  - `graph_name: str`
  - `final_state: dict[str, Any] | None = None`
  - `interrupts: tuple[InterruptInfo, ...] = ()`
  - `node_timings: tuple[NodeTiming, ...] = ()`
  - `token_usage: TokenUsage = Field(default_factory=TokenUsage)`
  - `total_duration_ms: float`
  - `error: RunError | None = None`
- `classify_error(exc: BaseException) -> ErrorKind`:
  - `RETRYABLE`: `RetryableRuntimeError`, `TimeoutError`, `ConnectionError`, `psycopg.OperationalError`, `psycopg.InterfaceError`, `psycopg_pool.PoolTimeout`.
  - `TERMINAL`: `TerminalRuntimeError`, `ValueError`, `TypeError`, `KeyError`, `ValidationError`, `GraphRecursionError`, and any unclassified exception (fail safe — never silently retry unknown logic bugs).

### 3.4 Config-Driven `GraphRegistry` (`runtime/registry.py`)
- `GraphFactory = Callable[[BaseCheckpointSaver[Any]], Any]` (returns a LangGraph `CompiledStateGraph`).
- `GraphRegistry.register(name: str, factory: GraphFactory, *, overwrite: bool = False) -> None`: validates non-empty name and callable factory; rejects duplicates unless `overwrite=True`.
- `GraphRegistry.from_settings(settings: AppSettings) -> GraphRegistry`: iterates `settings.runtime.graphs`, expects `"module.path:attribute"` format, dynamically imports via `importlib.import_module`, validates callable, and raises `InvalidGraphFactoryError` immediately on any bad entry.
- `GraphRegistry.compile(name: str, checkpointer: BaseCheckpointSaver[Any]) -> Any`: looks up factory (raising `GraphNotFoundError` if missing) and returns `factory(checkpointer)`.

### 3.5 Telemetry Callback (`runtime/callbacks.py`)
- `RunTelemetryCallback(AsyncCallbackHandler)`:
  - `on_chain_start` / `on_chain_end` / `on_chain_error`: records timing only when `metadata.get("langgraph_node")` is present and `parent_run_id` is the graph-level run (or tracks per-`run_id` entries keyed by `langgraph_node` without double-counting nested sub-chains inside a node). Stores `last_node_name` so `RunError.node_name` identifies the failing node.
  - `on_llm_end`: reads `generation.message.usage_metadata` (`input_tokens`, `output_tokens`, `total_tokens`) with fallback to `response.llm_output.get("token_usage")`, attributing usage to both run totals and `by_node[node_name]`.

### 3.6 `GraphRunner` (`runtime/runner.py`)
- Async context manager managing its `AsyncConnectionPool`:
  - `GraphRunner.from_settings(settings: AppSettings, registry: GraphRegistry, *, secret_store: SecretStore | None = None) -> GraphRunner`
  - Opens `AsyncConnectionPool(dsn, open=False, kwargs={"autocommit": True, "prepare_threshold": 0, "options": "-c search_path=checkpoint,public"})` and constructs `AsyncPostgresSaver(pool)`.
  - **Explicitly never calls `await saver.setup()`** — Alembic owns all DDL.
- Execution methods:
  - `async def run(self, incident_id: str, graph_name: str, input_state: Mapping[str, Any], *, recursion_limit: int | None = None) -> RunResult`
  - `async def resume(self, incident_id: str, graph_name: str, *, resume_value: Any = None, recursion_limit: int | None = None) -> RunResult`:
    - `resume_value is None`: calls `graph.ainvoke(None, config)` to resume from the latest saved Postgres checkpoint after a crash/cancellation.
    - `resume_value is not None`: calls `graph.ainvoke(Command(resume=resume_value), config)` to resume from an `interrupt()` pause with injected input.
  - `async def get_state(self, incident_id: str, graph_name: str) -> Any`: thin wrapper over `graph.aget_state(config)` for inspecting checkpoint/interrupt state.
- Interrupt & error handling:
  - After `ainvoke`, inspects `result.get("__interrupt__")` and/or `await graph.aget_state(config)` for pending interrupts. If present, returns `RunResult(status=RunStatus.INTERRUPTED, interrupts=(...), final_state=..., node_timings=..., token_usage=..., total_duration_ms=...)`; otherwise `RunStatus.COMPLETED`.
  - Always re-raises `asyncio.CancelledError` untouched so task cancellation cleanly aborts a runner without swallowing cancellation.
  - Catches all other `Exception`s, classifies via `classify_error(exc)`, and returns `RunResult(status=RunStatus.FAILED, error=RunError(...), node_timings=..., token_usage=..., total_duration_ms=...)`.

---

## 4. Database Migration, Config & ADR

### 4.1 Alembic Migration (`libs/db/migrations/versions/0002_langgraph_checkpoints.py`)
- `revision = "0002_langgraph_checkpoints"`, `down_revision = "0001_initial_backbone"`.
- Explicitly creates the 4 LangGraph checkpointer tables and indexes inside the `checkpoint` schema (`checkpoint.checkpoint_migrations`, `checkpoint.checkpoints`, `checkpoint.checkpoint_blobs`, `checkpoint.checkpoint_writes`) matching the exact DDL and migration version rows of the pinned `langgraph-checkpoint-postgres` package (`AsyncPostgresSaver.MIGRATIONS`), leaving `public.alembic_version` completely untouched.
- `downgrade()` drops all 4 tables in `checkpoint`.
- `libs/db/tests/test_migrations.py` verifies single head == `"0002_langgraph_checkpoints"`, full `upgrade -> downgrade -> upgrade` cycle, and all 4 tables present in schema `checkpoint` (0 in `public`).
- `libs/runtime/tests/test_checkpoint_schema.py` verifies `checkpoint.checkpoint_migrations` max version and table columns match installed `AsyncPostgresSaver.MIGRATIONS`.

### 4.2 Config (`libs/config/config/settings.py`)
- Add `RuntimeSettings(BaseModel)`:
  - `graphs: dict[str, str] = Field(default_factory=dict)`
  - `default_recursion_limit: int = Field(default=25, ge=1)`
- Add `runtime: RuntimeSettings = Field(default_factory=RuntimeSettings)` on `AppSettings`.
- Regenerate `docs/config.md` via `make config-docs` and add unit tests in `libs/config/tests/test_settings.py`.

### 4.3 ADR (`docs/adr/0006-checkpointing-strategy.md`)
- Title: `# 6. LangGraph Checkpointing Strategy (Roadmap ADR-003)`.
- Covers: per-node checkpoint granularity, `incident:{incident_id}:{graph_name}` thread-ID scheme, Alembic-only schema management in Postgres `checkpoint` schema, and retention policy (retain all checkpoints for now; TTL-based pruning after terminal incident states noted as future work).

---

## 5. Testing Strategy & CI

- **Unit tests (`libs/runtime/tests/test_models_and_registry.py`):**
  - `make_thread_id`, `classify_error`, `GraphRegistry` (config loading, duplicate guard, invalid path, missing graph), `FakeChatModel` usage metadata.
- **Real Postgres integration tests (`libs/runtime/tests/test_runner_postgres.py` + `test_checkpoint_schema.py`):**
  - Runs against Compose Postgres migrated via Alembic (`upgrade_head`).
  - **AC #1 + #4:** 3-node toy graph loaded via `RuntimeSettings.graphs` runs end-to-end → `RunStatus.COMPLETED`, 3 `NodeTiming` entries, non-zero total & per-node `TokenUsage`, and rows verified directly in `checkpoint.checkpoints` for `incident:{id}:toy`.
  - **AC #2 (ONE happy-path resume test):** 3-node toy graph with execution counters `{"gather": 0, "analyze": 0, "summarize": 0}`. Runner #1 executes node 1 (`gather`, count→1) and node 2 (`analyze`, count→1); after node 2's checkpoint commits to Postgres, a test gate fires before node 3 (`summarize`) performs work and cancels Runner #1's `asyncio.Task` (`task.cancel()`), closing Runner #1's pool (`counters == {"gather": 1, "analyze": 1, "summarize": 0}`). A fresh Runner #2 (`new pool + new AsyncPostgresSaver`) calls `resume(incident_id, "toy")` and completes with `counters == {"gather": 1, "analyze": 1, "summarize": 1}` (node 1 and node 2 executed exactly once).
  - **AC #3:** `toy_approval` graph pauses at `approval_gate` via `interrupt(...)` → `RunStatus.INTERRUPTED` with prompt payload → `resume(..., resume_value={"approved": True, "by": "alice"})` → `RunStatus.COMPLETED` with decision applied and node 1 (`propose`) executed only once.
  - **AC #5:** Spy confirms `AsyncPostgresSaver.setup` is never called by `GraphRunner`; schema drift test confirms `0002_langgraph_checkpoints` matches `AsyncPostgresSaver.MIGRATIONS`.
  - **Error classification:** Retryable vs. terminal node failures return `RunStatus.FAILED` with exact `ErrorKind` and `node_name`.
- **CI (`.github/workflows/ci.yml`):**
  - Add `libs_runtime` to `detect-changes` and start/teardown `docker compose` for `libs_runtime`.
  - Run `uv run scripts/security-audit.py` to confirm zero `pip-audit` CVEs across new LangGraph dependencies.
