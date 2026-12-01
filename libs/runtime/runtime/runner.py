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


def _extract_interrupts(
    raw_output: Any, state_snapshot: Any
) -> tuple[InterruptInfo, ...]:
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
                    interrupt_id=(
                        str(interrupt_id) if interrupt_id is not None else None
                    ),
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
                    interrupt_id=(
                        str(interrupt_id) if interrupt_id is not None else None
                    ),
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

    async def check_health(self) -> bool:
        """Return True if the checkpointer Postgres connection pool responds to SELECT 1."""
        if self._pool is None:
            return False
        try:
            async with self._pool.connection() as conn, conn.cursor() as cur:
                await cur.execute("SELECT 1;")
                row = await cur.fetchone()
                return row is not None
        except Exception:  # noqa: BLE001
            return False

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
            status = RunStatus.INTERRUPTED if interrupts else RunStatus.COMPLETED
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
