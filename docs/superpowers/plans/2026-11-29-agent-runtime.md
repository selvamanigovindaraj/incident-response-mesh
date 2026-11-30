# Reusable Agent Runtime (`libs/runtime`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build `libs/runtime/` — the reusable LangGraph execution & PostgreSQL checkpointing runtime (`GraphRunner`, config-driven `GraphRegistry`, per-node timings & token usage, error taxonomy, `interrupt()`/resume, Alembic-managed `checkpoint.*` tables, toy graph demo script, and ADR-0006) that every Phase 5 agent will ride on.

**Architecture:** `libs/runtime/` directly wraps LangGraph (`StateGraph`, `Command`, `interrupt`) and `langgraph-checkpoint-postgres` (`AsyncPostgresSaver`) over a dedicated `AsyncConnectionPool` configured with `autocommit=True`, `prepare_threshold=0`, and `options="-c search_path=checkpoint,public"`. Alembic migration `0002_langgraph_checkpoints.py` in `libs/db/` exclusively manages the 4 LangGraph tables inside the `checkpoint` schema (`saver.setup()` is never called at runtime). `libs/config/` gains a small `RuntimeSettings` model for config-driven graph factories.

**Tech Stack:** Python 3.12, `langgraph`, `langgraph-checkpoint-postgres`, `langchain-core`, `psycopg[binary]`, `psycopg-pool`, `alembic`, `pydantic` v2, `pytest` + `pytest-asyncio`, `mypy --strict`, `ruff`, Docker Compose Postgres 16 (`pgvector`).

**Spec:** [docs/superpowers/specs/2026-11-29-agent-runtime-design.md](../../specs/2026-11-29-agent-runtime-design.md)

## Global Constraints

- Python `>=3.12`; `ruff check .`, `ruff format --check .`, `mypy . --strict`, and `pytest --cov=. --cov-fail-under=80` must pass on every modified/created package (`libs/config`, `libs/db`, `libs/runtime`).
- Do **not** modify `libs/ports` or `libs/events`.
- **Never** call `AsyncPostgresSaver.setup()` at runtime — Alembic migration `0002_langgraph_checkpoints.py` exclusively creates the 4 tables inside the `checkpoint` schema.
- Zero external LLM API calls in tests or demo script — use deterministic `FakeChatModel`.
- Keep resume testing strictly to **one** happy-path crash/resume test (deep crash/partition chaos testing is deferred to 10.1).
- Never stage or delete pre-existing untracked files (`AGENTS.md`, `patch.py`, `patch_dockerfile.py`).
- Run `uv run scripts/security-audit.py` after updating `uv.lock` to confirm zero `pip-audit` CVEs.

---

## File Map

- **Modify:**
  - `libs/config/config/settings.py` — `RuntimeSettings`, `AppSettings.runtime`
  - `libs/config/tests/test_settings.py` — unit tests for `RuntimeSettings`
  - `docs/config.md` — regenerated via `make config-docs`
  - `libs/db/tests/test_migrations.py` — update head check to `0002_langgraph_checkpoints` and assert 4 `checkpoint.*` tables
  - `.github/workflows/ci.yml` — add `libs_runtime` filter + Compose startup/teardown
  - `uv.lock` — updated for `libs/runtime` workspace package
- **Create:**
  - `docs/adr/0006-checkpointing-strategy.md` — ADR-0006 (roadmap ADR-003)
  - `libs/db/migrations/versions/0002_langgraph_checkpoints.py` — explicit schema-qualified DDL for LangGraph's 4 tables in `checkpoint` schema
  - `libs/runtime/pyproject.toml`
  - `libs/runtime/README.md`
  - `libs/runtime/runtime/__init__.py`
  - `libs/runtime/runtime/py.typed`
  - `libs/runtime/runtime/models.py`
  - `libs/runtime/runtime/errors.py`
  - `libs/runtime/runtime/registry.py`
  - `libs/runtime/runtime/callbacks.py`
  - `libs/runtime/runtime/fake_llm.py`
  - `libs/runtime/runtime/runner.py`
  - `libs/runtime/runtime/examples/__init__.py`
  - `libs/runtime/runtime/examples/toy_graph.py`
  - `libs/runtime/examples/demo_toy_graph.py`
  - `libs/runtime/tests/test_models_and_registry.py`
  - `libs/runtime/tests/test_checkpoint_schema.py`
  - `libs/runtime/tests/test_runner_postgres.py`

---

### Task 1: Config Seam (`RuntimeSettings` in `libs/config`)

**Files:**
- Modify: `libs/config/config/settings.py:60-90`
- Modify: `libs/config/tests/test_settings.py`
- Modify: `docs/config.md`

**Interfaces:**
- Produces:
  - `config.settings.RuntimeSettings(BaseModel)` with `graphs: dict[str, str] = Field(default_factory=dict)` and `default_recursion_limit: int = Field(default=25, ge=1)`
  - `config.settings.AppSettings.runtime: RuntimeSettings`

- [ ] **Step 1: Write failing tests in `libs/config/tests/test_settings.py`**

Append to `libs/config/tests/test_settings.py`:

```python
def test_runtime_settings_defaults_and_env_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.delenv("RUNTIME__GRAPHS", raising=False)
    monkeypatch.delenv("RUNTIME__DEFAULT_RECURSION_LIMIT", raising=False)
    settings = AppSettings(service_name="runtime-test")
    assert settings.runtime.graphs == {}
    assert settings.runtime.default_recursion_limit == 25

    monkeypatch.setenv(
        "RUNTIME__GRAPHS",
        '{"toy":"runtime.examples.toy_graph:build_toy_graph"}',
    )
    monkeypatch.setenv("RUNTIME__DEFAULT_RECURSION_LIMIT", "40")
    loaded = AppSettings(service_name="runtime-test")
    assert loaded.runtime.graphs == {
        "toy": "runtime.examples.toy_graph:build_toy_graph"
    }
    assert loaded.runtime.default_recursion_limit == 40


def test_runtime_recursion_limit_must_be_positive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.setenv("RUNTIME__DEFAULT_RECURSION_LIMIT", "0")
    with pytest.raises(ValidationError):
        AppSettings(service_name="runtime-test")
```

- [ ] **Step 2: Run test to verify failure**

Run: `cd libs/config && uv run pytest tests/test_settings.py -v`  
Expected: FAIL (`AttributeError: 'AppSettings' object has no attribute 'runtime'`).

- [ ] **Step 3: Implement `RuntimeSettings` and regenerate `docs/config.md`**

In `libs/config/config/settings.py`, add right below `IngestorSettings`:

```python
class RuntimeSettings(BaseModel):
    graphs: dict[str, str] = Field(default_factory=dict)
    default_recursion_limit: int = Field(default=25, ge=1)
```

And add on `AppSettings`:

```python
    runtime: RuntimeSettings = Field(default_factory=RuntimeSettings)
```

Regenerate docs: `make config-docs`

- [ ] **Step 4: Run `libs/config` checks**

Run:
```bash
cd libs/config && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80
```
Expected: All PASS.

- [ ] **Step 5: Commit Task 1**

```bash
git add libs/config/config/settings.py libs/config/tests/test_settings.py docs/config.md
git commit -m "feat(config): add RuntimeSettings for config-driven graph registry"
```

---

### Task 2: Checkpointing ADR (`docs/adr/0006-checkpointing-strategy.md`) & CI Filter

**Files:**
- Create: `docs/adr/0006-checkpointing-strategy.md`
- Modify: `.github/workflows/ci.yml`

- [ ] **Step 1: Write `docs/adr/0006-checkpointing-strategy.md`**

Create `docs/adr/0006-checkpointing-strategy.md`:

```markdown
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
```

- [ ] **Step 2: Update `.github/workflows/ci.yml`**

1. In `detect-changes` `filters`, add `libs_runtime`:
   ```yaml
            libs_runtime:
              - 'libs/runtime/**'
              - 'libs/db/**'
              - 'libs/config/**'
              - 'libs/ports/**'
              - 'docker-compose.yml'
              - 'pyproject.toml'
              - 'uv.lock'
   ```
2. Include `matrix.package == 'libs_runtime'` in both `Start stateful dependencies (Compose)` and `Teardown stateful dependencies (Compose)` conditions in the `test` job.

- [ ] **Step 3: Validate CI YAML**

Run: `python3 -c "import yaml; yaml.safe_load(open('.github/workflows/ci.yml'))"`  
Expected: Exit 0.

- [ ] **Step 4: Commit Task 2**

```bash
git add docs/adr/0006-checkpointing-strategy.md .github/workflows/ci.yml
git commit -m "docs(adr,ci): add ADR-0006 checkpointing strategy and libs_runtime CI job"
```

---

### Task 3: `libs/runtime` Core Package, Models, Registry, Callbacks, Fake LLM, Runner, Toy Graphs & Demo Script

**Files:**
- Create: `libs/runtime/pyproject.toml`
- Create: `libs/runtime/README.md`
- Create: `libs/runtime/runtime/__init__.py`
- Create: `libs/runtime/runtime/py.typed`
- Create: `libs/runtime/runtime/models.py`
- Create: `libs/runtime/runtime/errors.py`
- Create: `libs/runtime/runtime/registry.py`
- Create: `libs/runtime/runtime/callbacks.py`
- Create: `libs/runtime/runtime/fake_llm.py`
- Create: `libs/runtime/runtime/runner.py`
- Create: `libs/runtime/runtime/examples/__init__.py`
- Create: `libs/runtime/runtime/examples/toy_graph.py`
- Create: `libs/runtime/examples/demo_toy_graph.py`
- Test: `libs/runtime/tests/test_models_and_registry.py`
- Modify: `uv.lock`

**Interfaces:**
- Consumes: `config.settings.AppSettings`, `config.settings.RuntimeSettings`, `ports.interfaces.SecretStore`, `adapters.env_secret_store.EnvSecretStore` (or minimal `EnvSecretStore` fallback — note `libs/runtime` can depend on `adapters` OR resolve `SecretRef` via a tiny `EnvSecretStore`? Depend on `adapters` or implement no duplicate store — check: `adapters` is already a lightweight workspace package with `EnvSecretStore` in `adapters.env_secret_store` with zero extra deps! Adding `"adapters"` to `libs/runtime` deps reuses `EnvSecretStore` directly with zero duplication!)
- Produces:
  - `runtime.make_thread_id(incident_id: str, graph_name: str) -> str`
  - `runtime.RunResult`, `RunStatus`, `ErrorKind`, `RunError`, `NodeTiming`, `NodeTokenUsage`, `TokenUsage`, `InterruptInfo`
  - `runtime.RetryableRuntimeError`, `TerminalRuntimeError`, `GraphNotFoundError`, `InvalidGraphFactoryError`, `classify_error`
  - `runtime.GraphRegistry` (`register`, `from_settings`, `compile`, `names`)
  - `runtime.RunTelemetryCallback`
  - `runtime.FakeChatModel`
  - `runtime.GraphRunner` (`from_settings`, `run`, `resume`, `get_state`)
  - `runtime.examples.toy_graph.build_toy_graph`, `make_toy_graph_factory`, `build_toy_approval_graph`, `make_toy_approval_graph_factory`

- [ ] **Step 1: Create `libs/runtime/pyproject.toml`, `README.md`, `__init__.py`, `py.typed` and run `uv sync`**

Create `libs/runtime/pyproject.toml`:

```toml
[project]
name = "runtime"
version = "0.1.0"
description = "Reusable LangGraph agent execution and PostgreSQL checkpointing runtime"
readme = "README.md"
requires-python = ">=3.12"
dependencies = [
    "adapters",
    "config",
    "langchain-core>=0.3.0",
    "langgraph>=0.3.0",
    "langgraph-checkpoint-postgres>=2.0.0",
    "ports",
    "psycopg[binary]>=3.1.0",
    "psycopg-pool>=3.2.0",
    "pydantic>=2.0.0",
]

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.uv.sources]
adapters = { workspace = true }
config = { workspace = true }
db = { workspace = true }
ports = { workspace = true }

[dependency-groups]
dev = [
    "db",
    "mypy>=1.9.0",
    "pytest>=8.0.0",
    "pytest-asyncio>=0.23.0",
    "pytest-cov>=4.1.0",
    "ruff>=0.3.0",
    "tzdata>=2024.1",
]
```

Create `libs/runtime/README.md`:

```markdown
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
```

Create empty `libs/runtime/runtime/py.typed` and `libs/runtime/runtime/examples/__init__.py`.

Run:
```bash
cd libs/runtime && uv sync --all-extras
uv run python -c "import importlib.metadata as m; from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver; print('version:', m.version('langgraph-checkpoint-postgres')); print('count:', len(AsyncPostgresSaver.MIGRATIONS)); [print(f'--- {i} ---\n{s}') for i, s in enumerate(AsyncPostgresSaver.MIGRATIONS)]"
```
Record the exact printed `AsyncPostgresSaver.MIGRATIONS` list for Task 4 (`0002_langgraph_checkpoints.py`).

- [ ] **Step 2: Write failing unit tests in `libs/runtime/tests/test_models_and_registry.py`**

Create `libs/runtime/tests/test_models_and_registry.py`:

```python
from __future__ import annotations

from typing import Any

import psycopg
import psycopg_pool
import pytest
from config.settings import AppSettings
from langchain_core.messages import HumanMessage
from langgraph.checkpoint.memory import MemorySaver
from langgraph.errors import GraphRecursionError

from runtime.errors import (
    GraphNotFoundError,
    InvalidGraphFactoryError,
    RetryableRuntimeError,
    TerminalRuntimeError,
    classify_error,
)
from runtime.fake_llm import FakeChatModel, ScriptedResponse
from runtime.models import ErrorKind, make_thread_id
from runtime.registry import GraphRegistry


def test_make_thread_id_formats_and_validates() -> None:
    assert make_thread_id("inc-42", "triage") == "incident:inc-42:triage"
    assert make_thread_id(" inc-42 ", " triage ") == "incident:inc-42:triage"

    for bad_inc, bad_graph in [
        ("", "triage"),
        ("   ", "triage"),
        ("inc-1", ""),
        ("inc:1", "triage"),
        ("inc-1", "tri:age"),
    ]:
        with pytest.raises(ValueError):
            make_thread_id(bad_inc, bad_graph)


def test_classify_error_taxonomy() -> None:
    assert classify_error(RetryableRuntimeError("transient")) == ErrorKind.RETRYABLE
    assert classify_error(TimeoutError("timed out")) == ErrorKind.RETRYABLE
    assert classify_error(ConnectionError("reset")) == ErrorKind.RETRYABLE
    assert classify_error(psycopg.OperationalError("conn lost")) == ErrorKind.RETRYABLE
    assert classify_error(psycopg.InterfaceError("closed")) == ErrorKind.RETRYABLE
    assert classify_error(psycopg_pool.PoolTimeout("pool full")) == ErrorKind.RETRYABLE

    assert classify_error(TerminalRuntimeError("bad input")) == ErrorKind.TERMINAL
    assert classify_error(ValueError("bad")) == ErrorKind.TERMINAL
    assert classify_error(TypeError("bad")) == ErrorKind.TERMINAL
    assert classify_error(KeyError("missing")) == ErrorKind.TERMINAL
    assert classify_error(GraphRecursionError("loop")) == ErrorKind.TERMINAL
    assert classify_error(RuntimeError("unknown bug")) == ErrorKind.TERMINAL


def test_registry_register_compile_and_from_settings() -> None:
    registry = GraphRegistry()
    settings = AppSettings(
        service_name="runtime-unit",
        runtime={
            "graphs": {
                "toy": "runtime.examples.toy_graph:build_toy_graph",
                "toy_approval": "runtime.examples.toy_graph:build_toy_approval_graph",
            }
        },  # type: ignore[arg-type]
    )
    from_cfg = GraphRegistry.from_settings(settings)
    assert set(from_cfg.names()) == {"toy", "toy_approval"}

    compiled = from_cfg.compile("toy", MemorySaver())
    assert compiled is not None

    with pytest.raises(GraphNotFoundError):
        from_cfg.compile("does-not-exist", MemorySaver())

    def _dummy_factory(_cp: Any) -> Any:
        return object()

    registry.register("custom", _dummy_factory)
    with pytest.raises(ValueError, match="already registered"):
        registry.register("custom", _dummy_factory)
    registry.register("custom", _dummy_factory, overwrite=True)


@pytest.mark.parametrize(
    "bad_spec",
    [
        "no_colon_separator",
        "nonexistent.module.xyz:factory",
        "runtime.examples.toy_graph:missing_attr",
        "runtime.examples.toy_graph:__name__",
    ],
)
def test_registry_from_settings_rejects_invalid_factory_specs(bad_spec: str) -> None:
    settings = AppSettings(
        service_name="runtime-unit",
        runtime={"graphs": {"bad": bad_spec}},  # type: ignore[arg-type]
    )
    with pytest.raises(InvalidGraphFactoryError):
        GraphRegistry.from_settings(settings)


@pytest.mark.asyncio
async def test_fake_chat_model_emits_deterministic_usage_metadata() -> None:
    llm = FakeChatModel(
        responses=[
            ScriptedResponse(content="step-1", input_tokens=11, output_tokens=7),
            ScriptedResponse(content="step-2", input_tokens=13, output_tokens=5),
        ]
    )
    msg1 = await llm.ainvoke([HumanMessage(content="hello")])
    msg2 = await llm.ainvoke([HumanMessage(content="world")])
    assert msg1.content == "step-1"
    assert msg1.usage_metadata == {
        "input_tokens": 11,
        "output_tokens": 7,
        "total_tokens": 18,
    }
    assert msg2.content == "step-2"
    assert msg2.usage_metadata == {
        "input_tokens": 13,
        "output_tokens": 5,
        "total_tokens": 18,
    }
```

- [ ] **Step 3: Implement `models.py`, `errors.py`, `registry.py`, `callbacks.py`, `fake_llm.py`, `runner.py`, `examples/toy_graph.py`, `examples/demo_toy_graph.py`, and `__init__.py`**

Create `libs/runtime/runtime/models.py`:

```python
from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


def make_thread_id(incident_id: str, graph_name: str) -> str:
    """Build canonical checkpoint thread_id 'incident:{incident_id}:{graph_name}'."""
    inc = incident_id.strip()
    graph = graph_name.strip()
    if not inc or ":" in inc:
        raise ValueError(
            "incident_id must be a non-empty string without ':' characters"
        )
    if not graph or ":" in graph:
        raise ValueError(
            "graph_name must be a non-empty string without ':' characters"
        )
    return f"incident:{inc}:{graph}"


class RunStatus(StrEnum):
    COMPLETED = "completed"
    INTERRUPTED = "interrupted"
    FAILED = "failed"


class ErrorKind(StrEnum):
    RETRYABLE = "retryable"
    TERMINAL = "terminal"


class NodeTiming(BaseModel):
    model_config = ConfigDict(frozen=True)

    node_name: str
    duration_ms: float
    started_at: datetime
    finished_at: datetime


class NodeTokenUsage(BaseModel):
    model_config = ConfigDict(frozen=True)

    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0


class TokenUsage(BaseModel):
    model_config = ConfigDict(frozen=True)

    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    by_node: dict[str, NodeTokenUsage] = Field(default_factory=dict)


class InterruptInfo(BaseModel):
    model_config = ConfigDict(frozen=True)

    interrupt_id: str | None = None
    value: Any
    resumable: bool = True


class RunError(BaseModel):
    model_config = ConfigDict(frozen=True)

    kind: ErrorKind
    error_type: str
    message: str
    node_name: str | None = None


class RunResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    status: RunStatus
    thread_id: str
    incident_id: str
    graph_name: str
    final_state: dict[str, Any] | None = None
    interrupts: tuple[InterruptInfo, ...] = ()
    node_timings: tuple[NodeTiming, ...] = ()
    token_usage: TokenUsage = Field(default_factory=TokenUsage)
    total_duration_ms: float
    error: RunError | None = None
```

Create `libs/runtime/runtime/errors.py`:

```python
from __future__ import annotations

import psycopg
import psycopg_pool

from runtime.models import ErrorKind


class RuntimeExecutionError(RuntimeError):
    """Base error for agent runtime failures."""


class RetryableRuntimeError(RuntimeExecutionError):
    """Explicitly transient failure eligible for retry."""


class TerminalRuntimeError(RuntimeExecutionError):
    """Non-retryable failure that should stop execution immediately."""


class GraphNotFoundError(TerminalRuntimeError):
    """Raised when a requested graph name is not present in GraphRegistry."""


class InvalidGraphFactoryError(TerminalRuntimeError):
    """Raised when a configured graph factory import spec cannot be loaded."""


_RETRYABLE_EXCEPTIONS: tuple[type[BaseException], ...] = (
    RetryableRuntimeError,
    TimeoutError,
    ConnectionError,
    psycopg.OperationalError,
    psycopg.InterfaceError,
    psycopg_pool.PoolTimeout,
)


def classify_error(exc: BaseException) -> ErrorKind:
    """Classify an execution exception as retryable vs terminal."""
    if isinstance(exc, TerminalRuntimeError):
        return ErrorKind.TERMINAL
    if isinstance(exc, _RETRYABLE_EXCEPTIONS):
        return ErrorKind.RETRYABLE
    return ErrorKind.TERMINAL
```

Create `libs/runtime/runtime/registry.py`:

```python
from __future__ import annotations

import importlib
from collections.abc import Callable
from typing import Any

from config.settings import AppSettings
from langgraph.checkpoint.base import BaseCheckpointSaver

from runtime.errors import GraphNotFoundError, InvalidGraphFactoryError

GraphFactory = Callable[[BaseCheckpointSaver[Any]], Any]


def _load_factory(import_spec: str) -> GraphFactory:
    if ":" not in import_spec:
        raise InvalidGraphFactoryError(
            f"Invalid graph factory spec {import_spec!r}; expected 'module.path:factory_fn'"
        )
    module_path, attr_name = import_spec.split(":", 1)
    if not module_path.strip() or not attr_name.strip():
        raise InvalidGraphFactoryError(
            f"Invalid graph factory spec {import_spec!r}; module and attribute must be non-empty"
        )
    try:
        module = importlib.import_module(module_path)
    except Exception as exc:
        raise InvalidGraphFactoryError(
            f"Could not import module {module_path!r} for graph factory: {exc}"
        ) from exc

    factory = getattr(module, attr_name, None)
    if factory is None or not callable(factory):
        raise InvalidGraphFactoryError(
            f"Attribute {attr_name!r} in {module_path!r} is missing or not callable"
        )
    return factory  # type: ignore[no-any-return]


class GraphRegistry:
    """Registry mapping graph names to LangGraph compiled-graph factories."""

    def __init__(self) -> None:
        self._factories: dict[str, GraphFactory] = {}

    def register(
        self,
        name: str,
        factory: GraphFactory,
        *,
        overwrite: bool = False,
    ) -> None:
        key = name.strip()
        if not key or ":" in key:
            raise ValueError(
                "graph name must be a non-empty string without ':' characters"
            )
        if not callable(factory):
            raise TypeError("graph factory must be callable")
        if key in self._factories and not overwrite:
            raise ValueError(f"graph {key!r} is already registered")
        self._factories[key] = factory

    @classmethod
    def from_settings(cls, settings: AppSettings) -> GraphRegistry:
        registry = cls()
        for name, import_spec in settings.runtime.graphs.items():
            registry.register(name, _load_factory(import_spec))
        return registry

    def compile(self, name: str, checkpointer: BaseCheckpointSaver[Any]) -> Any:
        factory = self._factories.get(name)
        if factory is None:
            raise GraphNotFoundError(
                f"Graph {name!r} is not registered (available: {sorted(self._factories)})"
            )
        return factory(checkpointer)

    def names(self) -> tuple[str, ...]:
        return tuple(self._factories.keys())
```

Create `libs/runtime/runtime/callbacks.py`:

```python
from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from langchain_core.callbacks import AsyncCallbackHandler
from langchain_core.outputs import LLMResult

from runtime.models import NodeTiming, NodeTokenUsage, TokenUsage


class RunTelemetryCallback(AsyncCallbackHandler):
    """Collects per-node wall times, active node attribution, and LLM token counts."""

    def __init__(self) -> None:
        super().__init__()
        self._active_nodes: dict[UUID, tuple[str, float, datetime]] = {}
        self._node_timings: list[NodeTiming] = []
        self._run_to_node: dict[UUID, str] = {}
        self._node_tokens: dict[str, list[int]] = {}
        self._total_input: int = 0
        self._total_output: int = 0
        self._total_tokens: int = 0
        self.last_node_name: str | None = None

    async def on_chain_start(
        self,
        serialized: dict[str, Any] | None,
        inputs: dict[str, Any],
        *,
        run_id: UUID,
        parent_run_id: UUID | None = None,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        node_name = (metadata or {}).get("langgraph_node")
        if not isinstance(node_name, str) or not node_name:
            return
        self._run_to_node[run_id] = node_name
        # Only time the top-level node execution (not nested chains inside the same node)
        if parent_run_id not in self._run_to_node:
            self._active_nodes[run_id] = (
                node_name,
                time.perf_counter(),
                datetime.now(UTC),
            )
            self.last_node_name = node_name

    async def on_chain_end(
        self,
        outputs: dict[str, Any],
        *,
        run_id: UUID,
        parent_run_id: UUID | None = None,
        tags: list[str] | None = None,
        **kwargs: Any,
    ) -> None:
        started = self._active_nodes.pop(run_id, None)
        if started is not None:
            node_name, start_perf, started_at = started
            duration_ms = (time.perf_counter() - start_perf) * 1000.0
            self._node_timings.append(
                NodeTiming(
                    node_name=node_name,
                    duration_ms=duration_ms,
                    started_at=started_at,
                    finished_at=datetime.now(UTC),
                )
            )
        self._run_to_node.pop(run_id, None)

    async def on_chain_error(
        self,
        error: BaseException,
        *,
        run_id: UUID,
        parent_run_id: UUID | None = None,
        tags: list[str] | None = None,
        **kwargs: Any,
    ) -> None:
        started = self._active_nodes.pop(run_id, None)
        if started is not None:
            node_name, start_perf, started_at = started
            self.last_node_name = node_name
            duration_ms = (time.perf_counter() - start_perf) * 1000.0
            self._node_timings.append(
                NodeTiming(
                    node_name=node_name,
                    duration_ms=duration_ms,
                    started_at=started_at,
                    finished_at=datetime.now(UTC),
                )
            )
        self._run_to_node.pop(run_id, None)

    async def on_llm_end(
        self,
        response: LLMResult,
        *,
        run_id: UUID,
        parent_run_id: UUID | None = None,
        tags: list[str] | None = None,
        **kwargs: Any,
    ) -> None:
        in_tok = 0
        out_tok = 0
        tot_tok = 0
        found_usage = False

        for gen_list in response.generations:
            for gen in gen_list:
                msg = getattr(gen, "message", None)
                usage = getattr(msg, "usage_metadata", None)
                if isinstance(usage, dict):
                    i = int(usage.get("input_tokens", 0))
                    o = int(usage.get("output_tokens", 0))
                    t = int(usage.get("total_tokens", i + o))
                    in_tok += i
                    out_tok += o
                    tot_tok += t
                    found_usage = True

        if not found_usage and isinstance(response.llm_output, dict):
            token_usage = response.llm_output.get("token_usage")
            if isinstance(token_usage, dict):
                in_tok = int(
                    token_usage.get("prompt_tokens", token_usage.get("input_tokens", 0))
                )
                out_tok = int(
                    token_usage.get(
                        "completion_tokens", token_usage.get("output_tokens", 0)
                    )
                )
                tot_tok = int(token_usage.get("total_tokens", in_tok + out_tok))

        self._total_input += in_tok
        self._total_output += out_tok
        self._total_tokens += tot_tok

        node_name = (
            self._run_to_node.get(parent_run_id)
            if parent_run_id is not None
            else None
        ) or self.last_node_name
        if node_name:
            bucket = self._node_tokens.setdefault(node_name, [0, 0, 0])
            bucket[0] += in_tok
            bucket[1] += out_tok
            bucket[2] += tot_tok

    @property
    def node_timings(self) -> tuple[NodeTiming, ...]:
        return tuple(self._node_timings)

    @property
    def token_usage(self) -> TokenUsage:
        return TokenUsage(
            input_tokens=self._total_input,
            output_tokens=self._total_output,
            total_tokens=self._total_tokens,
            by_node={
                name: NodeTokenUsage(
                    input_tokens=vals[0],
                    output_tokens=vals[1],
                    total_tokens=vals[2],
                )
                for name, vals in self._node_tokens.items()
            },
        )
```

Create `libs/runtime/runtime/fake_llm.py`:

```python
from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from langchain_core.callbacks import CallbackManagerForLLMRun
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from pydantic import BaseModel, ConfigDict, Field, PrivateAttr


class ScriptedResponse(BaseModel):
    """Single deterministic response emitted by FakeChatModel."""

    model_config = ConfigDict(frozen=True)

    content: str
    input_tokens: int = Field(default=10, ge=0)
    output_tokens: int = Field(default=5, ge=0)


class FakeChatModel(BaseChatModel):
    """Deterministic zero-network ChatModel for runtime unit and integration tests."""

    responses: tuple[ScriptedResponse, ...] = Field(default_factory=tuple)
    default_prefix: str = "fake-response"
    _call_index: int = PrivateAttr(default=0)

    def __init__(
        self,
        responses: Sequence[ScriptedResponse] = (),
        *,
        default_prefix: str = "fake-response",
    ) -> None:
        super().__init__(
            responses=tuple(responses),
            default_prefix=default_prefix,
        )

    @property
    def _llm_type(self) -> str:
        return "irm-fake-chat-model"

    def _next_response(self, messages: list[BaseMessage]) -> ScriptedResponse:
        idx = self._call_index
        self._call_index += 1
        if idx < len(self.responses):
            return self.responses[idx]
        prompt_text = " ".join(str(m.content) for m in messages)
        content = f"{self.default_prefix}-{idx + 1}"
        input_tokens = max(1, len(prompt_text.split()) + 4)
        output_tokens = max(1, len(content.split()) + 2)
        return ScriptedResponse(
            content=content,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
        )

    def _generate(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: CallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> ChatResult:
        item = self._next_response(messages)
        ai_msg = AIMessage(
            content=item.content,
            usage_metadata={
                "input_tokens": item.input_tokens,
                "output_tokens": item.output_tokens,
                "total_tokens": item.input_tokens + item.output_tokens,
            },
        )
        return ChatResult(generations=[ChatGeneration(message=ai_msg)])
```

Create `libs/runtime/runtime/runner.py`:

```python
from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping
from types import TracebackType
from typing import Any, Self

from adapters.env_secret_store import EnvSecretStore
from config.settings import AppSettings
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.types import Command
from ports.interfaces import SecretStore
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from runtime.callbacks import RunTelemetryCallback
from runtime.errors import classify_error
from runtime.models import (
    InterruptInfo,
    RunError,
    RunResult,
    RunStatus,
    make_thread_id,
)
from runtime.registry import GraphRegistry


def _extract_interrupts(raw_output: Any, state_snapshot: Any) -> tuple[InterruptInfo, ...]:
    items: list[InterruptInfo] = []
    raw_interrupts: Any = None
    if isinstance(raw_output, Mapping):
        raw_interrupts = raw_output.get("__interrupt__")

    if raw_interrupts:
        for entry in raw_interrupts:
            interrupt_id = getattr(entry, "id", None)
            if interrupt_id is None:
                ns = getattr(entry, "ns", None)
                interrupt_id = ":".join(str(p) for p in ns) if ns else None
            value = getattr(entry, "value", entry)
            resumable = bool(getattr(entry, "resumable", True))
            items.append(
                InterruptInfo(
                    interrupt_id=str(interrupt_id) if interrupt_id is not None else None,
                    value=value,
                    resumable=resumable,
                )
            )
        return tuple(items)

    # Fallback: inspect state snapshot tasks for pending interrupts
    tasks = getattr(state_snapshot, "tasks", ()) if state_snapshot is not None else ()
    for task in tasks:
        for entry in getattr(task, "interrupts", ()):
            interrupt_id = getattr(entry, "id", None)
            value = getattr(entry, "value", entry)
            resumable = bool(getattr(entry, "resumable", True))
            items.append(
                InterruptInfo(
                    interrupt_id=str(interrupt_id) if interrupt_id is not None else None,
                    value=value,
                    resumable=resumable,
                )
            )
    return tuple(items)


class GraphRunner:
    """Executes and resumes registered LangGraph workflows with Postgres checkpointing."""

    def __init__(
        self,
        *,
        registry: GraphRegistry,
        dsn: str,
        default_recursion_limit: int = 25,
        schema: str = "checkpoint",
    ) -> None:
        self._registry = registry
        self._dsn = dsn
        self._default_recursion_limit = default_recursion_limit
        self._schema = schema
        self._pool: AsyncConnectionPool[Any] | None = None
        self._checkpointer: AsyncPostgresSaver | None = None

    @classmethod
    async def from_settings(
        cls,
        settings: AppSettings,
        registry: GraphRegistry | None = None,
        *,
        secret_store: SecretStore | None = None,
    ) -> GraphRunner:
        if settings.postgres.dsn is None:
            raise RuntimeError(
                "settings.postgres.dsn must be configured to start GraphRunner"
            )
        store = secret_store if secret_store is not None else EnvSecretStore()
        dsn = await settings.postgres.dsn.resolve(store)
        resolved_registry = (
            registry if registry is not None else GraphRegistry.from_settings(settings)
        )
        return cls(
            registry=resolved_registry,
            dsn=dsn,
            default_recursion_limit=settings.runtime.default_recursion_limit,
        )

    async def start(self) -> None:
        if self._pool is not None:
            return
        pool: AsyncConnectionPool[Any] = AsyncConnectionPool(
            conninfo=self._dsn,
            open=False,
            kwargs={
                "autocommit": True,
                "prepare_threshold": 0,
                "row_factory": dict_row,
                "options": f"-c search_path={self._schema},public",
            },
        )
        await pool.open()
        self._pool = pool
        # Never call saver.setup() here — Alembic (libs/db) owns all DDL.
        self._checkpointer = AsyncPostgresSaver(pool)

    async def stop(self) -> None:
        if self._pool is not None:
            try:
                await self._pool.close()
            finally:
                self._pool = None
                self._checkpointer = None

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.stop()

    def _require_checkpointer(self) -> AsyncPostgresSaver:
        if self._checkpointer is None:
            raise RuntimeError(
                "GraphRunner has not been started; use 'async with runner:' or call start()"
            )
        return self._checkpointer

    async def get_state(self, incident_id: str, graph_name: str) -> Any:
        checkpointer = self._require_checkpointer()
        thread_id = make_thread_id(incident_id, graph_name)
        graph = self._registry.compile(graph_name, checkpointer)
        return await graph.aget_state({"configurable": {"thread_id": thread_id}})

    async def run(
        self,
        incident_id: str,
        graph_name: str,
        input_state: Mapping[str, Any],
        *,
        recursion_limit: int | None = None,
    ) -> RunResult:
        return await self._execute(
            incident_id=incident_id,
            graph_name=graph_name,
            invoke_input=dict(input_state),
            recursion_limit=recursion_limit,
        )

    async def resume(
        self,
        incident_id: str,
        graph_name: str,
        *,
        resume_value: Any = None,
        recursion_limit: int | None = None,
    ) -> RunResult:
        invoke_input: Any = (
            None if resume_value is None else Command(resume=resume_value)
        )
        return await self._execute(
            incident_id=incident_id,
            graph_name=graph_name,
            invoke_input=invoke_input,
            recursion_limit=recursion_limit,
        )

    async def _execute(
        self,
        *,
        incident_id: str,
        graph_name: str,
        invoke_input: Any,
        recursion_limit: int | None,
    ) -> RunResult:
        checkpointer = self._require_checkpointer()
        thread_id = make_thread_id(incident_id, graph_name)
        callback = RunTelemetryCallback()
        start_perf = time.perf_counter()

        config: dict[str, Any] = {
            "configurable": {"thread_id": thread_id},
            "callbacks": [callback],
            "recursion_limit": (
                recursion_limit
                if recursion_limit is not None
                else self._default_recursion_limit
            ),
        }

        try:
            graph = self._registry.compile(graph_name, checkpointer)
            raw_output = await graph.ainvoke(invoke_input, config=config)
            state_snapshot = await graph.aget_state(
                {"configurable": {"thread_id": thread_id}}
            )
            interrupts = _extract_interrupts(raw_output, state_snapshot)
            final_state: dict[str, Any] | None = None
            if isinstance(raw_output, Mapping):
                final_state = {
                    k: v for k, v in raw_output.items() if k != "__interrupt__"
                }
            elif state_snapshot is not None and isinstance(
                getattr(state_snapshot, "values", None), Mapping
            ):
                final_state = dict(state_snapshot.values)

            total_ms = (time.perf_counter() - start_perf) * 1000.0
            status = (
                RunStatus.INTERRUPTED if interrupts else RunStatus.COMPLETED
            )
            return RunResult(
                status=status,
                thread_id=thread_id,
                incident_id=incident_id,
                graph_name=graph_name,
                final_state=final_state,
                interrupts=interrupts,
                node_timings=callback.node_timings,
                token_usage=callback.token_usage,
                total_duration_ms=total_ms,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            total_ms = (time.perf_counter() - start_perf) * 1000.0
            return RunResult(
                status=RunStatus.FAILED,
                thread_id=thread_id,
                incident_id=incident_id,
                graph_name=graph_name,
                final_state=None,
                interrupts=(),
                node_timings=callback.node_timings,
                token_usage=callback.token_usage,
                total_duration_ms=total_ms,
                error=RunError(
                    kind=classify_error(exc),
                    error_type=type(exc).__name__,
                    message=str(exc),
                    node_name=callback.last_node_name,
                ),
            )
```

Create `libs/runtime/runtime/examples/toy_graph.py`:

```python
from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, TypedDict

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import HumanMessage
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from runtime.fake_llm import FakeChatModel, ScriptedResponse
from runtime.registry import GraphFactory


class ToyState(TypedDict, total=False):
    incident_summary: str
    gathered: str
    analysis: str
    summary: str


class ApprovalState(TypedDict, total=False):
    target: str
    proposal: str
    approved: bool
    approver: str
    outcome: str


def make_toy_graph_factory(
    *,
    llm: BaseChatModel | None = None,
    counters: dict[str, int] | None = None,
    before_summarize: Callable[[], Awaitable[None]] | None = None,
) -> GraphFactory:
    """Create a 3-node toy graph factory (gather -> analyze -> summarize)."""
    model = (
        llm
        if llm is not None
        else FakeChatModel(
            responses=[
                ScriptedResponse(content="gathered-signals", input_tokens=12, output_tokens=6),
                ScriptedResponse(content="root-cause-oom", input_tokens=18, output_tokens=9),
                ScriptedResponse(content="summary-ready", input_tokens=15, output_tokens=7),
            ]
        )
    )

    def _factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
        async def gather(state: ToyState) -> dict[str, Any]:
            if counters is not None:
                counters["gather"] = counters.get("gather", 0) + 1
            resp = await model.ainvoke(
                [HumanMessage(content=f"gather:{state.get('incident_summary', '')}")]
            )
            return {"gathered": str(resp.content)}

        async def analyze(state: ToyState) -> dict[str, Any]:
            if counters is not None:
                counters["analyze"] = counters.get("analyze", 0) + 1
            resp = await model.ainvoke(
                [HumanMessage(content=f"analyze:{state.get('gathered', '')}")]
            )
            return {"analysis": str(resp.content)}

        async def summarize(state: ToyState) -> dict[str, Any]:
            if before_summarize is not None:
                await before_summarize()
            if counters is not None:
                counters["summarize"] = counters.get("summarize", 0) + 1
            resp = await model.ainvoke(
                [HumanMessage(content=f"summarize:{state.get('analysis', '')}")]
            )
            return {"summary": str(resp.content)}

        builder: StateGraph[Any] = StateGraph(ToyState)
        builder.add_node("gather", gather)
        builder.add_node("analyze", analyze)
        builder.add_node("summarize", summarize)
        builder.add_edge(START, "gather")
        builder.add_edge("gather", "analyze")
        builder.add_edge("analyze", "summarize")
        builder.add_edge("summarize", END)
        return builder.compile(checkpointer=checkpointer)

    return _factory


def build_toy_graph(checkpointer: BaseCheckpointSaver[Any]) -> Any:
    """Default config-loadable 3-node toy graph factory."""
    return make_toy_graph_factory()(checkpointer)


def make_toy_approval_graph_factory(
    *,
    llm: BaseChatModel | None = None,
    counters: dict[str, int] | None = None,
) -> GraphFactory:
    """Create a 3-node approval toy graph (propose -> approval_gate -> finalize)."""
    model = (
        llm
        if llm is not None
        else FakeChatModel(
            responses=[
                ScriptedResponse(
                    content="restart deployment", input_tokens=14, output_tokens=6
                )
            ]
        )
    )

    def _factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
        async def propose(state: ApprovalState) -> dict[str, Any]:
            if counters is not None:
                counters["propose"] = counters.get("propose", 0) + 1
            resp = await model.ainvoke(
                [HumanMessage(content=f"propose:{state.get('target', 'unknown')}")]
            )
            return {"proposal": str(resp.content)}

        async def approval_gate(state: ApprovalState) -> dict[str, Any]:
            if counters is not None:
                counters["approval_gate"] = counters.get("approval_gate", 0) + 1
            decision: dict[str, Any] = interrupt(
                {
                    "action": state.get("proposal", "restart"),
                    "target": state.get("target", "unknown"),
                }
            )
            return {
                "approved": bool(decision.get("approved", False)),
                "approver": str(decision.get("by", "unknown")),
            }

        async def finalize(state: ApprovalState) -> dict[str, Any]:
            if counters is not None:
                counters["finalize"] = counters.get("finalize", 0) + 1
            outcome = "executed" if state.get("approved") else "rejected"
            return {"outcome": outcome}

        builder: StateGraph[Any] = StateGraph(ApprovalState)
        builder.add_node("propose", propose)
        builder.add_node("approval_gate", approval_gate)
        builder.add_node("finalize", finalize)
        builder.add_edge(START, "propose")
        builder.add_edge("propose", "approval_gate")
        builder.add_edge("approval_gate", "finalize")
        builder.add_edge("finalize", END)
        return builder.compile(checkpointer=checkpointer)

    return _factory


def build_toy_approval_graph(checkpointer: BaseCheckpointSaver[Any]) -> Any:
    """Default config-loadable approval toy graph factory."""
    return make_toy_approval_graph_factory()(checkpointer)
```

Create `libs/runtime/runtime/__init__.py`:

```python
from runtime.callbacks import RunTelemetryCallback
from runtime.errors import (
    GraphNotFoundError,
    InvalidGraphFactoryError,
    RetryableRuntimeError,
    RuntimeExecutionError,
    TerminalRuntimeError,
    classify_error,
)
from runtime.fake_llm import FakeChatModel, ScriptedResponse
from runtime.models import (
    ErrorKind,
    InterruptInfo,
    NodeTiming,
    NodeTokenUsage,
    RunError,
    RunResult,
    RunStatus,
    TokenUsage,
    make_thread_id,
)
from runtime.registry import GraphFactory, GraphRegistry
from runtime.runner import GraphRunner

__all__ = [
    "ErrorKind",
    "FakeChatModel",
    "GraphFactory",
    "GraphNotFoundError",
    "GraphRegistry",
    "GraphRunner",
    "InterruptInfo",
    "InvalidGraphFactoryError",
    "NodeTiming",
    "NodeTokenUsage",
    "RetryableRuntimeError",
    "RunError",
    "RunResult",
    "RunStatus",
    "RunTelemetryCallback",
    "RuntimeExecutionError",
    "ScriptedResponse",
    "TerminalRuntimeError",
    "TokenUsage",
    "classify_error",
    "make_thread_id",
]
```

Create `libs/runtime/examples/demo_toy_graph.py`:

```python
"""Runnable demo of libs/runtime against Alembic-migrated PostgreSQL.

Prerequisites:
    make deps-up && make db-migrate
"""

from __future__ import annotations

import asyncio
import uuid

from config.settings import AppSettings, PostgresSettings, RuntimeSettings

from runtime import GraphRegistry, GraphRunner


async def main() -> None:
    settings = AppSettings(
        service_name="runtime-demo",
        postgres=PostgresSettings(dsn="POSTGRES_DSN"),  # type: ignore[arg-type]
        runtime=RuntimeSettings(
            graphs={
                "toy": "runtime.examples.toy_graph:build_toy_graph",
                "toy_approval": "runtime.examples.toy_graph:build_toy_approval_graph",
            }
        ),
    )
    registry = GraphRegistry.from_settings(settings)
    incident_id = f"demo-{uuid.uuid4().hex[:8]}"

    runner = await GraphRunner.from_settings(settings, registry)
    async with runner:
        print(f"=== 1. Running 3-node toy graph for incident {incident_id} ===")
        result = await runner.run(
            incident_id,
            "toy",
            {"incident_summary": "frontend-proxy crashlooping in victim"},
        )
        print(result.model_dump_json(indent=2))

        print(f"\n=== 2. Running approval graph (interrupt + resume) for {incident_id} ===")
        paused = await runner.run(
            incident_id,
            "toy_approval",
            {"target": "victim/frontend-proxy"},
        )
        print("Paused:", paused.status, paused.interrupts)

        resumed = await runner.resume(
            incident_id,
            "toy_approval",
            resume_value={"approved": True, "by": "sre-oncall"},
        )
        print("Resumed:", resumed.status, resumed.final_state)


if __name__ == "__main__":
    asyncio.run(main())
```

- [ ] **Step 4: Run `libs/runtime` unit checks**

Run:
```bash
cd libs/runtime && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest tests/test_models_and_registry.py -v
```
Expected: All PASS.

- [ ] **Step 5: Commit Task 3**

```bash
git add uv.lock libs/runtime/
git commit -m "feat(runtime): add GraphRunner, GraphRegistry, callbacks, FakeChatModel, toy graphs, and demo script"
```

---

### Task 4: Alembic Migration `0002_langgraph_checkpoints` (`libs/db`) & Real Postgres Integration Tests (`libs/runtime`)

**Files:**
- Create: `libs/db/migrations/versions/0002_langgraph_checkpoints.py`
- Modify: `libs/db/tests/test_migrations.py`
- Create: `libs/runtime/tests/test_checkpoint_schema.py`
- Create: `libs/runtime/tests/test_runner_postgres.py`

**Interfaces:**
- Consumes: `AsyncPostgresSaver.MIGRATIONS` from installed `langgraph-checkpoint-postgres`, `db.migrate.upgrade_head`, `runtime.GraphRunner`, `runtime.GraphRegistry`, `runtime.examples.toy_graph.*`

- [ ] **Step 1: Create `libs/db/migrations/versions/0002_langgraph_checkpoints.py`**

Using the exact `AsyncPostgresSaver.MIGRATIONS` DDL inspected in Task 3 Step 1, write explicit `checkpoint.*` schema-qualified SQL in `upgrade()` (creating `checkpoint.checkpoint_migrations`, `checkpoint.checkpoints`, `checkpoint.checkpoint_blobs`, `checkpoint.checkpoint_writes`, all indexes, and inserting `checkpoint.checkpoint_migrations(v)` rows for every migration index `0 .. len(MIGRATIONS) - 1`). Note: if any upstream statement uses `CREATE INDEX CONCURRENTLY`, use standard transactional `CREATE INDEX IF NOT EXISTS` inside Alembic's transaction (functionally identical index on fresh tables without failing inside a transaction block!). In `downgrade()`, drop the 4 tables cleanly:

```python
def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS checkpoint.checkpoint_writes;")
    op.execute("DROP TABLE IF EXISTS checkpoint.checkpoint_blobs;")
    op.execute("DROP TABLE IF EXISTS checkpoint.checkpoints;")
    op.execute("DROP TABLE IF EXISTS checkpoint.checkpoint_migrations;")
```

- [ ] **Step 2: Update `libs/db/tests/test_migrations.py`**

1. Update `test_alembic_has_single_head`:
   ```python
   assert heads[0] == "0002_langgraph_checkpoints"
   ```
2. In `test_upgrade_downgrade_upgrade_and_pgvector_query`:
   - Assert all 4 LangGraph tables (`checkpoint_blobs`, `checkpoint_migrations`, `checkpoint_writes`, `checkpoints`) exist in schema `checkpoint` and **none** exist in `public`:
     ```python
     cur.execute(
         "SELECT table_name FROM information_schema.tables "
         "WHERE table_schema = 'checkpoint' ORDER BY table_name;"
     )
     assert [row[0] for row in cur.fetchall()] == [
         "checkpoint_blobs",
         "checkpoint_migrations",
         "checkpoint_writes",
         "checkpoints",
     ]
     cur.execute(
         "SELECT table_name FROM information_schema.tables "
         "WHERE table_schema = 'public' AND table_name LIKE 'checkpoint%';"
     )
     assert cur.fetchall() == []
     ```

Run `make deps-up` and verify `libs/db`:
```bash
cd libs/db && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80 -v
```

- [ ] **Step 3: Create `libs/runtime/tests/test_checkpoint_schema.py` (Alembic vs LangGraph drift guard)**

Create `libs/runtime/tests/test_checkpoint_schema.py`:

```python
from __future__ import annotations

import os

import psycopg
from db.migrate import upgrade_head
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://irm_user:irm_password@localhost:5432/irm_db"
)


def test_alembic_checkpoint_schema_matches_langgraph_migrations() -> None:
    upgrade_head(POSTGRES_DSN)

    expected_max_version = len(AsyncPostgresSaver.MIGRATIONS) - 1
    with psycopg.connect(POSTGRES_DSN) as conn, conn.cursor() as cur:
        cur.execute("SELECT MAX(v), COUNT(*) FROM checkpoint.checkpoint_migrations;")
        row = cur.fetchone()
        assert row is not None
        assert row[0] == expected_max_version
        assert row[1] == len(AsyncPostgresSaver.MIGRATIONS)

        cur.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'checkpoint' ORDER BY table_name;"
        )
        assert [r[0] for r in cur.fetchall()] == [
            "checkpoint_blobs",
            "checkpoint_migrations",
            "checkpoint_writes",
            "checkpoints",
        ]
```

- [ ] **Step 4: Create `libs/runtime/tests/test_runner_postgres.py` (E2E, ONE Resume Test, Interrupt Test, Error Taxonomy & No-`setup()` Guard)**

Create `libs/runtime/tests/test_runner_postgres.py`:

```python
from __future__ import annotations

import asyncio
import os
import uuid
from typing import Any, TypedDict
from unittest.mock import AsyncMock

import psycopg
import pytest
from config.settings import AppSettings, PostgresSettings, RuntimeSettings
from db.migrate import upgrade_head
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph

from runtime import (
    ErrorKind,
    FakeChatModel,
    GraphRegistry,
    GraphRunner,
    RetryableRuntimeError,
    RunStatus,
    ScriptedResponse,
    make_thread_id,
)
from runtime.examples.toy_graph import (
    make_toy_approval_graph_factory,
    make_toy_graph_factory,
)

POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://irm_user:irm_password@localhost:5432/irm_db"
)


@pytest.fixture(scope="module", autouse=True)
def _ensure_migrated() -> None:
    upgrade_head(POSTGRES_DSN)


def _settings(
    monkeypatch: pytest.MonkeyPatch,
    *,
    graphs: dict[str, str] | None = None,
) -> AppSettings:
    monkeypatch.setenv("POSTGRES_DSN", POSTGRES_DSN)
    return AppSettings(
        service_name="runtime-integration-test",
        postgres=PostgresSettings(dsn="POSTGRES_DSN"),  # type: ignore[arg-type]
        runtime=RuntimeSettings(graphs=graphs or {}),
    )


@pytest.mark.asyncio
async def test_toy_graph_e2e_checkpoints_timings_tokens_and_no_runtime_setup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    setup_spy = AsyncMock(side_effect=AssertionError("setup() must never be called"))
    monkeypatch.setattr(AsyncPostgresSaver, "setup", setup_spy)

    settings = _settings(
        monkeypatch,
        graphs={"toy": "runtime.examples.toy_graph:build_toy_graph"},
    )
    incident_id = f"e2e-{uuid.uuid4().hex[:8]}"

    runner = await GraphRunner.from_settings(settings)
    async with runner:
        result = await runner.run(
            incident_id,
            "toy",
            {"incident_summary": "pod crashlooping"},
        )

    assert setup_spy.call_count == 0
    assert result.status == RunStatus.COMPLETED
    assert result.thread_id == make_thread_id(incident_id, "toy")
    assert result.final_state == {
        "incident_summary": "pod crashlooping",
        "gathered": "gathered-signals",
        "analysis": "root-cause-oom",
        "summary": "summary-ready",
    }
    assert [t.node_name for t in result.node_timings] == [
        "gather",
        "analyze",
        "summarize",
    ]
    assert all(t.duration_ms >= 0.0 for t in result.node_timings)
    assert result.token_usage.input_tokens == 45
    assert result.token_usage.output_tokens == 22
    assert result.token_usage.total_tokens == 67
    assert set(result.token_usage.by_node.keys()) == {"gather", "analyze", "summarize"}

    with psycopg.connect(POSTGRES_DSN) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) FROM checkpoint.checkpoints WHERE thread_id = %s;",
            (result.thread_id,),
        )
        row = cur.fetchone()
        assert row is not None
        assert int(row[0]) >= 3


@pytest.mark.asyncio
async def test_resume_after_mid_graph_kill_does_not_reexecute_node_1(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    incident_id = f"resume-{uuid.uuid4().hex[:8]}"
    counters: dict[str, int] = {"gather": 0, "analyze": 0, "summarize": 0}
    reached_node3 = asyncio.Event()
    kill_gate = asyncio.Event()

    async def _block_before_summarize() -> None:
        reached_node3.set()
        await kill_gate.wait()

    # Runner 1: killed mid-graph right after node 2 commits its checkpoint
    reg1 = GraphRegistry()
    reg1.register(
        "toy",
        make_toy_graph_factory(
            counters=counters,
            before_summarize=_block_before_summarize,
        ),
    )
    settings = _settings(monkeypatch)
    runner1 = await GraphRunner.from_settings(settings, reg1)
    async with runner1:
        task = asyncio.create_task(
            runner1.run(incident_id, "toy", {"incident_summary": "oom"})
        )
        await asyncio.wait_for(reached_node3.wait(), timeout=5.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert counters == {"gather": 1, "analyze": 1, "summarize": 0}

    # Runner 2: brand-new runner & connection pool resumes from Postgres checkpoint
    reg2 = GraphRegistry()
    reg2.register(
        "toy",
        make_toy_graph_factory(
            llm=FakeChatModel(
                responses=[
                    ScriptedResponse(
                        content="summary-ready", input_tokens=15, output_tokens=7
                    )
                ]
            ),
            counters=counters,
        ),
    )
    runner2 = await GraphRunner.from_settings(settings, reg2)
    async with runner2:
        resumed = await runner2.resume(incident_id, "toy")

    assert resumed.status == RunStatus.COMPLETED
    assert resumed.final_state is not None
    assert resumed.final_state["gathered"] == "gathered-signals"
    assert resumed.final_state["analysis"] == "root-cause-oom"
    assert resumed.final_state["summary"] == "summary-ready"
    assert counters == {"gather": 1, "analyze": 1, "summarize": 1}


@pytest.mark.asyncio
async def test_interrupt_and_resume_with_approval_input(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    incident_id = f"approve-{uuid.uuid4().hex[:8]}"
    counters: dict[str, int] = {"propose": 0, "approval_gate": 0, "finalize": 0}
    registry = GraphRegistry()
    registry.register("toy_approval", make_toy_approval_graph_factory(counters=counters))
    settings = _settings(monkeypatch)

    runner = await GraphRunner.from_settings(settings, registry)
    async with runner:
        paused = await runner.run(
            incident_id,
            "toy_approval",
            {"target": "victim/frontend-proxy"},
        )
        assert paused.status == RunStatus.INTERRUPTED
        assert len(paused.interrupts) == 1
        assert paused.interrupts[0].value == {
            "action": "restart deployment",
            "target": "victim/frontend-proxy",
        }
        assert counters["propose"] == 1
        assert counters["finalize"] == 0

        resumed = await runner.resume(
            incident_id,
            "toy_approval",
            resume_value={"approved": True, "by": "alice"},
        )

    assert resumed.status == RunStatus.COMPLETED
    assert resumed.final_state is not None
    assert resumed.final_state["approved"] is True
    assert resumed.final_state["approver"] == "alice"
    assert resumed.final_state["outcome"] == "executed"
    assert counters["propose"] == 1
    assert counters["finalize"] == 1


@pytest.mark.asyncio
async def test_runner_classifies_retryable_and_terminal_node_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _ErrState(TypedDict, total=False):
        mode: str

    def _err_factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
        async def boom(state: _ErrState) -> dict[str, Any]:
            if state.get("mode") == "retryable":
                raise RetryableRuntimeError("rate limited")
            raise ValueError("invalid plan")

        g: StateGraph[Any] = StateGraph(_ErrState)
        g.add_node("boom", boom)
        g.add_edge(START, "boom")
        g.add_edge("boom", END)
        return g.compile(checkpointer=checkpointer)

    registry = GraphRegistry()
    registry.register("err_graph", _err_factory)
    settings = _settings(monkeypatch)

    runner = await GraphRunner.from_settings(settings, registry)
    async with runner:
        r1 = await runner.run(f"err1-{uuid.uuid4().hex[:6]}", "err_graph", {"mode": "retryable"})
        r2 = await runner.run(f"err2-{uuid.uuid4().hex[:6]}", "err_graph", {"mode": "terminal"})

    assert r1.status == RunStatus.FAILED
    assert r1.error is not None
    assert r1.error.kind == ErrorKind.RETRYABLE
    assert r1.error.node_name == "boom"

    assert r2.status == RunStatus.FAILED
    assert r2.error is not None
    assert r2.error.kind == ErrorKind.TERMINAL
    assert r2.error.node_name == "boom"
```

- [ ] **Step 5: Run full verification across `libs/config`, `libs/db`, `libs/runtime`, demo script, and `security-audit.py`**

Run:
```bash
make deps-up
make db-migrate
(cd libs/config && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80)
(cd libs/db && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80)
(cd libs/runtime && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80 -v)
(cd libs/runtime && POSTGRES__DSN=POSTGRES_DSN POSTGRES_DSN=postgresql://irm_user:irm_password@localhost:5432/irm_db uv run python examples/demo_toy_graph.py)
uv run scripts/security-audit.py
```
Expected: All PASS (0 pip-audit findings, demo completes and prints timings, tokens, and interrupt/resume output).

- [ ] **Step 6: Commit Task 4**

```bash
git add libs/db/migrations/versions/0002_langgraph_checkpoints.py libs/db/tests/test_migrations.py libs/runtime/tests/test_checkpoint_schema.py libs/runtime/tests/test_runner_postgres.py
git commit -m "feat(db,runtime): add Alembic 0002 checkpoint migration and Postgres integration tests"
```
