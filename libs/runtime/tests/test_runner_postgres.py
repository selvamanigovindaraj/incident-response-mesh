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
        snapshot = await runner.get_state(incident_id, "toy")

    assert setup_spy.call_count == 0
    assert result.status == RunStatus.COMPLETED
    assert result.thread_id == make_thread_id(incident_id, "toy")
    assert result.final_state == {
        "incident_summary": "pod crashlooping",
        "gathered": "gathered-signals",
        "analysis": "root-cause-oom",
        "summary": "summary-ready",
    }
    assert snapshot.values == result.final_state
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
    registry.register(
        "toy_approval", make_toy_approval_graph_factory(counters=counters)
    )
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
        r1 = await runner.run(
            f"err1-{uuid.uuid4().hex[:6]}", "err_graph", {"mode": "retryable"}
        )
        r2 = await runner.run(
            f"err2-{uuid.uuid4().hex[:6]}", "err_graph", {"mode": "terminal"}
        )

    assert r1.status == RunStatus.FAILED
    assert r1.error is not None
    assert r1.error.kind == ErrorKind.RETRYABLE
    assert r1.error.node_name == "boom"

    assert r2.status == RunStatus.FAILED
    assert r2.error is not None
    assert r2.error.kind == ErrorKind.TERMINAL
    assert r2.error.node_name == "boom"


@pytest.mark.asyncio
async def test_runner_check_health_lifecycle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _settings(monkeypatch)
    runner = await GraphRunner.from_settings(settings, GraphRegistry())

    assert await runner.check_health() is False

    async with runner:
        assert await runner.check_health() is True

        assert runner._pool is not None

        def _failing_connection(*_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError("postgres unreachable")

        monkeypatch.setattr(runner._pool, "connection", _failing_connection)
        assert await runner.check_health() is False

    assert await runner.check_health() is False
