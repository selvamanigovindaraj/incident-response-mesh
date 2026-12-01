from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TypedDict

import httpx
import pytest
from adapters.redis_queue import RedisStreamQueue
from config.settings import (
    AppSettings,
    LocksSettings,
    PostgresSettings,
    QueueSettings,
    RuntimeSettings,
    WorkerSettings,
)
from db.migrate import upgrade_head
from domain.incident import Severity
from events import AlertReceived, wrap
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from pydantic import ValidationError
from redis.asyncio import Redis
from runtime import GraphRegistry
from runtime.errors import RetryableRuntimeError, TerminalRuntimeError

from worker.dedup import dedup_key
from worker.dlq import DLQStore
from worker.retry import retry_zset_key
from worker.service import WorkerService

REDIS_URL = os.environ.get("QUEUE__REDIS_URL", "redis://localhost:6379/0")
POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://irm_user:irm_password@localhost:5432/irm_db"
)
SERVICE_ROOT = Path(__file__).resolve().parents[1]


class HardeningState(TypedDict, total=False):
    incident_id: str
    event_id: str
    alertname: str
    replay_provenance: dict[str, str]
    done: bool


def build_poison_probe_graph(checkpointer: BaseCheckpointSaver[Any]) -> Any:
    """Config-loadable graph that calls os._exit(42) on poison alerts, succeeds otherwise."""
    redis_url = os.environ.get(
        "WORKER_TEST_REDIS_URL",
        os.environ.get("QUEUE__REDIS_URL", "redis://localhost:6379/0"),
    )
    prefix = os.environ["WORKER_TEST_KEY_PREFIX"]
    worker_id = os.environ.get("WORKER__WORKER_ID", "unknown")

    async def process(state: HardeningState) -> dict[str, Any]:
        alertname = str(state.get("alertname", ""))
        incident_id = str(state.get("incident_id", "unknown"))
        if alertname == "PoisonCrash":
            os._exit(42)

        client = Redis.from_url(redis_url)
        try:
            await client.set(f"{prefix}:healthy_done:{incident_id}", worker_id)
        finally:
            await client.aclose()
        return {"done": True}

    builder: StateGraph[Any] = StateGraph(HardeningState)
    builder.add_node("process", process)
    builder.add_edge(START, "process")
    builder.add_edge("process", END)
    return builder.compile(checkpointer=checkpointer)


@pytest.fixture(scope="module", autouse=True)
def _ensure_postgres_migrated() -> None:
    upgrade_head(POSTGRES_DSN)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _make_alert(
    *,
    incident_id: str,
    event_id: str,
    alertname: str = "HighErrorRate",
) -> AlertReceived:
    now = datetime.now(UTC)
    return AlertReceived(
        event_id=event_id,
        incident_id=incident_id,
        causation_id=f"cause-{event_id}",
        produced_by="hardening-test",
        occurred_at=now,
        alertname=alertname,
        namespace="victim",
        service="checkout",
        fingerprint=f"fp-{event_id}",
        severity=Severity.SEV2,
        fired_at=now,
    )


def _redis_settings(
    monkeypatch: pytest.MonkeyPatch,
    *,
    worker_id: str,
    topic: str,
    group: str,
    max_concurrency: int = 1,
    visibility_timeout_seconds: float = 5.0,
    max_deliveries: int = 3,
    retry_max_attempts: int = 3,
    unknown_max_retries: int = 1,
    retry_base_delay_seconds: float = 0.2,
    retry_poll_interval_seconds: float = 0.05,
    dedup_ledger_ttl_seconds: float | None = None,
) -> AppSettings:
    monkeypatch.setenv("POSTGRES_DSN", POSTGRES_DSN)
    return AppSettings(
        _env_file=None,
        service_name="worker-hardening-test",
        queue=QueueSettings(
            backend="redis",
            redis_url=REDIS_URL,
            dedup_window_seconds=0.0,
            visibility_timeout_seconds=visibility_timeout_seconds,
            max_deliveries=max_deliveries,
        ),
        locks=LocksSettings(backend="redis", redis_url=REDIS_URL),
        postgres=PostgresSettings(dsn="POSTGRES_DSN"),  # type: ignore[arg-type]
        runtime=RuntimeSettings(graphs={}),
        worker=WorkerSettings(
            worker_id=worker_id,
            topic=topic,
            consumer_group=group,
            max_concurrency=max_concurrency,
            heartbeat_interval_seconds=0.3,
            heartbeat_ttl_seconds=2.0,
            shutdown_grace_seconds=2.0,
            event_routes={"AlertReceived": "hardening"},
            probe_host="127.0.0.1",
            probe_port=_free_port(),
            retry_max_attempts=retry_max_attempts,
            unknown_max_retries=unknown_max_retries,
            retry_base_delay_seconds=retry_base_delay_seconds,
            retry_poll_interval_seconds=retry_poll_interval_seconds,
            dedup_ledger_ttl_seconds=dedup_ledger_ttl_seconds,
        ),
    )


async def _wait_until(
    predicate: Any,
    *,
    timeout: float = 20.0,
    interval: float = 0.05,
    description: str = "condition",
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        val = predicate()
        if asyncio.iscoroutine(val):
            val = await val
        if val:
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"Timed out after {timeout:.1f}s waiting for {description}")


async def _wait_for_probe(port: int, *, timeout: float = 15.0) -> None:
    async with httpx.AsyncClient(timeout=1.0) as client:

        async def _healthy() -> bool:
            try:
                h = await client.get(f"http://127.0.0.1:{port}/healthz")
                r = await client.get(f"http://127.0.0.1:{port}/readyz")
                return h.status_code == 200 and r.status_code == 200
            except httpx.HTTPError:
                return False

        await _wait_until(
            _healthy,
            timeout=timeout,
            interval=0.1,
            description=f"probe on port {port}",
        )


async def _pending_count(redis_client: Redis, topic: str, group: str) -> int:
    summary = await redis_client.xpending(topic, group)
    return int(summary["pending"])


def _run_cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "worker.cli", *args],
        check=True,
        capture_output=True,
        text=True,
        cwd=str(SERVICE_ROOT),
    )


@pytest.mark.asyncio
async def test_duplicate_delivery_3x_executes_once_with_2_dedup_hits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC #1: Same idempotency_key delivered 3x -> executes once, 2 dedup hits, XPENDING == 0."""
    run_id = uuid.uuid4().hex[:8]
    topic = f"mesh.test.hardening.ac1.{run_id}"
    group = f"mesh-workers-h-ac1-{run_id}"
    worker_id = f"w-h-ac1-{run_id}"
    event_id = f"evt-dup-{run_id}"

    exec_count = 0

    def _factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
        async def work(state: HardeningState) -> dict[str, Any]:
            nonlocal exec_count
            exec_count += 1
            return {"done": True}

        g: StateGraph[Any] = StateGraph(HardeningState)
        g.add_node("work", work)
        g.add_edge(START, "work")
        g.add_edge("work", END)
        return g.compile(checkpointer=checkpointer)

    registry = GraphRegistry()
    registry.register("hardening", _factory)
    settings = _redis_settings(
        monkeypatch,
        worker_id=worker_id,
        topic=topic,
        group=group,
        max_concurrency=1,
    )
    worker = WorkerService(settings, graph_registry=registry, enable_probe_server=False)

    redis_client = Redis.from_url(REDIS_URL)
    queue = RedisStreamQueue(redis_client, dedup_window=0.0)
    alert = _make_alert(incident_id=f"unassigned:h-ac1-{run_id}", event_id=event_id)
    msg = wrap(alert)

    try:
        # Publish the exact same message (same idempotency_key) 3 times
        for _ in range(3):
            await queue.publish(topic, msg)

        run_task = asyncio.create_task(worker.run_forever())
        try:

            async def _done() -> bool:
                return (
                    worker.metrics.dedup_hits_total._value.get() == 2.0
                    and await _pending_count(redis_client, topic, group) == 0
                )

            await _wait_until(
                _done,
                timeout=15.0,
                description="1 execution and 2 dedup hits with XPENDING == 0",
            )
        finally:
            worker.request_shutdown()
            await asyncio.wait_for(run_task, timeout=10.0)

        assert exec_count == 1
        assert worker.metrics.dedup_hits_total._value.get() == 2.0
        assert (
            worker.metrics.messages_total.labels(outcome="completed")._value.get()
            == 1.0
        )
        assert (
            worker.metrics.messages_total.labels(outcome="dedup_skipped")._value.get()
            == 2.0
        )
        assert await _pending_count(redis_client, topic, group) == 0
    finally:
        await redis_client.delete(
            topic,
            f"{topic}.dlq",
            retry_zset_key(topic, group),
            dedup_key(group, msg.idempotency_key),
            f"mesh:workers:heartbeat:{worker_id}",
        )
        await redis_client.aclose()


@pytest.mark.asyncio
async def test_retryable_error_backoff_succeeds_on_attempt_2_no_dlq(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC #2: RetryableRuntimeError backs off via Redis ZSET, succeeds on attempt 2, DLQ empty."""
    run_id = uuid.uuid4().hex[:8]
    topic = f"mesh.test.hardening.ac2.{run_id}"
    group = f"mesh-workers-h-ac2-{run_id}"
    worker_id = f"w-h-ac2-{run_id}"

    attempt_timestamps: list[float] = []

    def _factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
        async def flaky(state: HardeningState) -> dict[str, Any]:
            attempt_timestamps.append(time.monotonic())
            if len(attempt_timestamps) == 1:
                raise RetryableRuntimeError("transient upstream 503")
            return {"done": True}

        g: StateGraph[Any] = StateGraph(HardeningState)
        g.add_node("flaky", flaky)
        g.add_edge(START, "flaky")
        g.add_edge("flaky", END)
        return g.compile(checkpointer=checkpointer)

    registry = GraphRegistry()
    registry.register("hardening", _factory)
    settings = _redis_settings(
        monkeypatch,
        worker_id=worker_id,
        topic=topic,
        group=group,
        retry_max_attempts=3,
        retry_base_delay_seconds=0.3,
        retry_poll_interval_seconds=0.05,
    )
    worker = WorkerService(settings, graph_registry=registry, enable_probe_server=False)

    redis_client = Redis.from_url(REDIS_URL)
    queue = RedisStreamQueue(redis_client, dedup_window=0.0)
    msg = wrap(
        _make_alert(
            incident_id=f"unassigned:h-ac2-{run_id}",
            event_id=f"evt-ret-{run_id}",
        )
    )

    try:
        await queue.publish(topic, msg)
        run_task = asyncio.create_task(worker.run_forever())
        try:

            async def _succeeded_on_retry() -> bool:
                completed_total = (
                    worker.metrics.messages_total.labels(
                        outcome="completed"
                    )._value.get()
                    + worker.metrics.messages_total.labels(
                        outcome="resumed_completed"
                    )._value.get()
                )
                return (
                    len(attempt_timestamps) == 2
                    and completed_total == 1.0
                    and await _pending_count(redis_client, topic, group) == 0
                )

            await _wait_until(
                _succeeded_on_retry,
                timeout=15.0,
                description="attempt 2 completion after ZSET backoff",
            )
        finally:
            worker.request_shutdown()
            await asyncio.wait_for(run_task, timeout=10.0)

        assert len(attempt_timestamps) == 2
        assert (attempt_timestamps[1] - attempt_timestamps[0]) >= 0.25
        assert worker.metrics.retries_total.labels(tier="retryable")._value.get() == 1.0
        assert worker.metrics.dlq_depth._value.get() == 0.0
        assert worker.metrics.retry_queue_depth._value.get() == 0.0
        assert await redis_client.xlen(f"{topic}.dlq") == 0
        assert await redis_client.zcard(retry_zset_key(topic, group)) == 0
        assert await _pending_count(redis_client, topic, group) == 0
    finally:
        await redis_client.delete(
            topic,
            f"{topic}.dlq",
            retry_zset_key(topic, group),
            dedup_key(group, msg.idempotency_key),
            f"mesh:workers:heartbeat:{worker_id}",
        )
        await redis_client.aclose()


@pytest.mark.asyncio
async def test_unknown_error_retries_once_then_routes_to_dlq(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """3-tier policy: bare RuntimeError (UNKNOWN) retries once, then routes to DLQ."""
    run_id = uuid.uuid4().hex[:8]
    topic = f"mesh.test.hardening.unk.{run_id}"
    group = f"mesh-workers-h-unk-{run_id}"
    worker_id = f"w-h-unk-{run_id}"

    exec_count = 0

    def _factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
        async def boom(state: HardeningState) -> dict[str, Any]:
            nonlocal exec_count
            exec_count += 1
            raise RuntimeError("unclassified failure")

        g: StateGraph[Any] = StateGraph(HardeningState)
        g.add_node("boom", boom)
        g.add_edge(START, "boom")
        g.add_edge("boom", END)
        return g.compile(checkpointer=checkpointer)

    registry = GraphRegistry()
    registry.register("hardening", _factory)
    settings = _redis_settings(
        monkeypatch,
        worker_id=worker_id,
        topic=topic,
        group=group,
        unknown_max_retries=1,
        retry_base_delay_seconds=0.2,
        retry_poll_interval_seconds=0.05,
    )
    worker = WorkerService(settings, graph_registry=registry, enable_probe_server=False)

    redis_client = Redis.from_url(REDIS_URL)
    queue = RedisStreamQueue(redis_client, dedup_window=0.0)
    dlq_store = DLQStore(redis_client)
    msg = wrap(
        _make_alert(
            incident_id=f"unassigned:h-unk-{run_id}",
            event_id=f"evt-unk-{run_id}",
        )
    )

    try:
        await queue.publish(topic, msg)
        run_task = asyncio.create_task(worker.run_forever())
        try:

            async def _landed_in_dlq() -> bool:
                return (
                    await dlq_store.depth(topic) == 1
                    and await _pending_count(redis_client, topic, group) == 0
                )

            await _wait_until(
                _landed_in_dlq,
                timeout=15.0,
                description="UNKNOWN error routed to DLQ after 1 retry",
            )
        finally:
            worker.request_shutdown()
            await asyncio.wait_for(run_task, timeout=10.0)

        assert exec_count == 2
        assert worker.metrics.retries_total.labels(tier="unknown")._value.get() == 1.0
        assert (
            worker.metrics.dlq_routed_total.labels(
                reason="unknown_retry_exhausted"
            )._value.get()
            == 1.0
        )
        assert worker.metrics.dlq_depth._value.get() == 1.0

        entries = await dlq_store.list_entries(topic)
        assert len(entries) == 1
        assert entries[0].reason == "unknown_retry_exhausted"
        assert entries[0].error_kind == "unknown"
        assert entries[0].error_type == "RuntimeError"
        assert "unclassified failure" in entries[0].error_message
    finally:
        await redis_client.delete(
            topic,
            f"{topic}.dlq",
            retry_zset_key(topic, group),
            dedup_key(group, msg.idempotency_key),
            f"mesh:workers:heartbeat:{worker_id}",
        )
        await redis_client.aclose()


@pytest.mark.asyncio
async def test_terminal_error_routes_to_dlq_immediately_with_error_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC #3: TerminalRuntimeError routes straight to DLQ with 0 retries and error context."""
    run_id = uuid.uuid4().hex[:8]
    topic = f"mesh.test.hardening.ac3.{run_id}"
    group = f"mesh-workers-h-ac3-{run_id}"
    worker_id = f"w-h-ac3-{run_id}"

    exec_count = 0

    def _factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
        async def validate(state: HardeningState) -> dict[str, Any]:
            nonlocal exec_count
            exec_count += 1
            raise TerminalRuntimeError("invalid alert schema")

        g: StateGraph[Any] = StateGraph(HardeningState)
        g.add_node("validate", validate)
        g.add_edge(START, "validate")
        g.add_edge("validate", END)
        return g.compile(checkpointer=checkpointer)

    registry = GraphRegistry()
    registry.register("hardening", _factory)
    settings = _redis_settings(
        monkeypatch,
        worker_id=worker_id,
        topic=topic,
        group=group,
    )
    worker = WorkerService(settings, graph_registry=registry, enable_probe_server=False)

    redis_client = Redis.from_url(REDIS_URL)
    queue = RedisStreamQueue(redis_client, dedup_window=0.0)
    dlq_store = DLQStore(redis_client)
    msg = wrap(
        _make_alert(
            incident_id=f"unassigned:h-ac3-{run_id}",
            event_id=f"evt-term-{run_id}",
        )
    )

    try:
        await queue.publish(topic, msg)
        run_task = asyncio.create_task(worker.run_forever())
        try:

            async def _in_dlq() -> bool:
                return (
                    await dlq_store.depth(topic) == 1
                    and await _pending_count(redis_client, topic, group) == 0
                )

            await _wait_until(
                _in_dlq,
                timeout=15.0,
                description="terminal error routed directly to DLQ",
            )
        finally:
            worker.request_shutdown()
            await asyncio.wait_for(run_task, timeout=10.0)

        assert exec_count == 1
        assert worker.metrics.retries_total.labels(tier="retryable")._value.get() == 0.0
        assert worker.metrics.retries_total.labels(tier="unknown")._value.get() == 0.0
        assert (
            worker.metrics.dlq_routed_total.labels(reason="terminal_error")._value.get()
            == 1.0
        )
        assert worker.metrics.dlq_depth._value.get() == 1.0

        entries = await dlq_store.list_entries(topic)
        assert len(entries) == 1
        entry = entries[0]
        assert entry.reason == "terminal_error"
        assert entry.error_kind == "terminal"
        assert entry.error_type == "TerminalRuntimeError"
        assert "invalid alert schema" in entry.error_message
        assert entry.node_name == "validate"
        assert entry.worker_id == worker_id
        assert entry.delivery_count == "1"
        assert entry.failed_at
    finally:
        await redis_client.delete(
            topic,
            f"{topic}.dlq",
            retry_zset_key(topic, group),
            dedup_key(group, msg.idempotency_key),
            f"mesh:workers:heartbeat:{worker_id}",
        )
        await redis_client.aclose()


@pytest.mark.asyncio
async def test_poison_os_exit_routes_to_dlq_and_surviving_worker_stays_healthy() -> (
    None
):
    """AC #4: Real subprocess os._exit(42) poison message routes to DLQ after max_deliveries while surviving worker stays healthy."""
    run_id = uuid.uuid4().hex[:8]
    topic = f"mesh.test.hardening.ac4.{run_id}"
    group = f"mesh-workers-h-ac4-{run_id}"
    prefix = f"test:h-ac4:{run_id}"
    worker_ids = [f"w-poison-{i}-{run_id}" for i in range(3)]
    ports = [_free_port() for _ in range(3)]

    def _subprocess_env(*, worker_id: str, probe_port: int) -> dict[str, str]:
        env = dict(os.environ)
        existing_pythonpath = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = (
            f"{SERVICE_ROOT}{os.pathsep}{existing_pythonpath}"
            if existing_pythonpath
            else str(SERVICE_ROOT)
        )
        env.update(
            {
                "APP_ENV": "ci",
                "QUEUE__BACKEND": "redis",
                "QUEUE__REDIS_URL": REDIS_URL,
                "QUEUE__DEDUP_WINDOW_SECONDS": "0",
                "QUEUE__VISIBILITY_TIMEOUT_SECONDS": "0.6",
                "QUEUE__MAX_DELIVERIES": "2",
                "LOCKS__BACKEND": "redis",
                "LOCKS__REDIS_URL": REDIS_URL,
                "POSTGRES__DSN": "POSTGRES_DSN",
                "POSTGRES_DSN": POSTGRES_DSN,
                "RUNTIME__GRAPHS": json.dumps(
                    {
                        "poison_probe": (
                            "tests.test_hardening_integration:build_poison_probe_graph"
                        )
                    }
                ),
                "WORKER__WORKER_ID": worker_id,
                "WORKER__TOPIC": topic,
                "WORKER__CONSUMER_GROUP": group,
                "WORKER__MAX_CONCURRENCY": "1",
                "WORKER__HEARTBEAT_INTERVAL_SECONDS": "0.3",
                "WORKER__HEARTBEAT_TTL_SECONDS": "2.0",
                "WORKER__SHUTDOWN_GRACE_SECONDS": "2.0",
                "WORKER__EVENT_ROUTES": json.dumps({"AlertReceived": "poison_probe"}),
                "WORKER__PROBE_HOST": "127.0.0.1",
                "WORKER__PROBE_PORT": str(probe_port),
                "WORKER_TEST_REDIS_URL": REDIS_URL,
                "WORKER_TEST_KEY_PREFIX": prefix,
            }
        )
        return env

    redis_client = Redis.from_url(REDIS_URL)
    queue = RedisStreamQueue(redis_client, dedup_window=0.0)
    dlq_store = DLQStore(redis_client)
    procs: list[asyncio.subprocess.Process] = []
    healthy_incident = f"unassigned:healthy-{run_id}"
    healthy_sanitized = f"unassigned-healthy-{run_id}"

    try:
        # Start 3 real worker subprocesses
        for wid, port in zip(worker_ids, ports, strict=True):
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "worker.main",
                env=_subprocess_env(worker_id=wid, probe_port=port),
                cwd=str(SERVICE_ROOT),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            procs.append(proc)

        await asyncio.gather(*(_wait_for_probe(port, timeout=15.0) for port in ports))

        # Publish 1 poison alert that crashes the worker process with os._exit(42)
        poison_msg = wrap(
            _make_alert(
                incident_id=f"unassigned:poison-{run_id}",
                event_id=f"evt-poison-{run_id}",
                alertname="PoisonCrash",
            )
        )
        await queue.publish(topic, poison_msg)

        # Wait for poison message to crash 2 workers (max_deliveries=2) and be routed
        # pre-delivery to DLQ on delivery #3 by the surviving worker.
        async def _poison_in_dlq() -> bool:
            return (
                await dlq_store.depth(topic) == 1
                and await _pending_count(redis_client, topic, group) == 0
            )

        await _wait_until(
            _poison_in_dlq,
            timeout=20.0,
            interval=0.1,
            description="poison message routed to DLQ after max_deliveries crashes",
        )

        # Allow exited process handles to collect their exit codes
        await asyncio.sleep(0.2)
        crashed = [p for p in procs if p.returncode == 42]
        survivors = [
            (wid, port, p)
            for wid, port, p in zip(worker_ids, ports, procs, strict=True)
            if p.returncode is None
        ]
        assert len(crashed) == 2
        assert len(survivors) == 1

        survivor_wid, survivor_port, survivor_proc = survivors[0]

        # Verify DLQ entry has poison_max_deliveries metadata
        entries = await dlq_store.list_entries(topic)
        assert len(entries) == 1
        assert entries[0].reason == "poison_max_deliveries"
        assert entries[0].error_kind == "poison"
        assert entries[0].delivery_count == "3"

        # Verify surviving worker /healthz == 200 and processes a subsequent healthy alert
        async with httpx.AsyncClient(timeout=2.0) as client:
            health = await client.get(f"http://127.0.0.1:{survivor_port}/healthz")
            assert health.status_code == 200

        healthy_msg = wrap(
            _make_alert(
                incident_id=healthy_incident,
                event_id=f"evt-healthy-{run_id}",
                alertname="NormalAlert",
            )
        )
        await queue.publish(topic, healthy_msg)
        done_key = f"{prefix}:healthy_done:{healthy_sanitized}"
        await _wait_until(
            lambda: redis_client.exists(done_key),
            timeout=15.0,
            description="surviving worker processing subsequent healthy alert",
        )
        raw_done = await redis_client.get(done_key)
        assert raw_done is not None
        assert (
            raw_done.decode("utf-8") if isinstance(raw_done, bytes) else str(raw_done)
        ) == survivor_wid
        assert await _pending_count(redis_client, topic, group) == 0

        async with httpx.AsyncClient(timeout=2.0) as client:
            health_after = await client.get(f"http://127.0.0.1:{survivor_port}/healthz")
            assert health_after.status_code == 200

        survivor_proc.send_signal(signal.SIGTERM)
        assert await asyncio.wait_for(survivor_proc.wait(), timeout=10.0) == 0
    finally:
        for proc in procs:
            if proc.returncode is None:
                with suppress(Exception):
                    os.kill(proc.pid, signal.SIGKILL)
                    await asyncio.wait_for(proc.wait(), timeout=5.0)
        await redis_client.delete(
            topic,
            f"{topic}.dlq",
            retry_zset_key(topic, group),
            f"{prefix}:healthy_done:{healthy_sanitized}",
            *(f"mesh:workers:heartbeat:{wid}" for wid in worker_ids),
        )
        await redis_client.aclose()


@pytest.mark.asyncio
async def test_dlq_cli_ls_inspect_and_replay_with_provenance_lineage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC #5: mesh dlq ls / inspect / replay <id> succeeds on fixed handler with provenance lineage."""
    run_id = uuid.uuid4().hex[:8]
    topic = f"mesh.test.hardening.ac5.{run_id}"
    group = f"mesh-workers-h-ac5-{run_id}"
    worker1_id = f"w-h-ac5-broken-{run_id}"
    worker2_id = f"w-h-ac5-fixed-{run_id}"

    # Phase 1: Broken handler fails terminally -> lands in DLQ
    def _broken_factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
        async def broken(state: HardeningState) -> dict[str, Any]:
            raise TerminalRuntimeError("buggy v1 handler")

        g: StateGraph[Any] = StateGraph(HardeningState)
        g.add_node("broken", broken)
        g.add_edge(START, "broken")
        g.add_edge("broken", END)
        return g.compile(checkpointer=checkpointer)

    broken_registry = GraphRegistry()
    broken_registry.register("hardening", _broken_factory)
    settings1 = _redis_settings(
        monkeypatch, worker_id=worker1_id, topic=topic, group=group
    )
    worker1 = WorkerService(
        settings1, graph_registry=broken_registry, enable_probe_server=False
    )

    redis_client = Redis.from_url(REDIS_URL)
    queue = RedisStreamQueue(redis_client, dedup_window=0.0)
    dlq_store = DLQStore(redis_client)
    msg = wrap(
        _make_alert(
            incident_id=f"unassigned:h-ac5-{run_id}",
            event_id=f"evt-replay-{run_id}",
        )
    )

    try:
        await queue.publish(topic, msg)
        t1 = asyncio.create_task(worker1.run_forever())
        try:
            await _wait_until(
                lambda: dlq_store.depth(topic),
                timeout=15.0,
                description="broken handler routing message to DLQ",
            )
        finally:
            worker1.request_shutdown()
            await asyncio.wait_for(t1, timeout=10.0)

        # Phase 2: Verify `mesh dlq ls` (table + json) and `mesh dlq inspect`
        ls_table = _run_cli("dlq", "ls", "--topic", topic, "--redis-url", REDIS_URL)
        assert "terminal_error" in ls_table.stdout

        ls_json_proc = _run_cli(
            "dlq", "ls", "--topic", topic, "--redis-url", REDIS_URL, "--json"
        )
        listed = json.loads(ls_json_proc.stdout)
        assert len(listed) == 1
        dlq_id = str(listed[0]["dlq_id"])
        assert listed[0]["headers"]["dlq_reason"] == "terminal_error"

        inspect_proc = _run_cli(
            "dlq", "inspect", dlq_id, "--topic", topic, "--redis-url", REDIS_URL
        )
        inspected = json.loads(inspect_proc.stdout)
        assert inspected["dlq_id"] == dlq_id
        assert inspected["headers"]["dlq_error_type"] == "TerminalRuntimeError"
        assert "buggy v1 handler" in inspected["headers"]["dlq_error_message"]

        # Seed stale producer & consumer dedup keys to verify replay clears both
        prod_dedup = f"dedup:{topic}:{msg.idempotency_key}"
        cons_dedup = dedup_key(group, msg.idempotency_key)
        await redis_client.set(prod_dedup, "1", px=60000)
        await redis_client.set(cons_dedup, "1", px=60000)

        # Phase 3: Replay via `mesh dlq replay`
        replay_proc = _run_cli(
            "dlq",
            "replay",
            dlq_id,
            "--topic",
            topic,
            "--group",
            group,
            "--replayed-by",
            "oncall-test",
            "--redis-url",
            REDIS_URL,
            "--json",
        )
        replay_data = json.loads(replay_proc.stdout)
        assert replay_data["deleted_from_dlq"] is True
        assert replay_data["replay_headers"]["x-replay-of-dlq-id"] == dlq_id
        assert replay_data["replay_headers"]["x-replay-count"] == "1"
        assert replay_data["replay_headers"]["x-replay-lineage"] == dlq_id
        assert replay_data["replay_headers"]["x-replayed-by"] == "oncall-test"

        # DLQ depth dropped 1 -> 0 and both dedup keys were cleared
        assert await dlq_store.depth(topic) == 0
        assert await redis_client.exists(prod_dedup) == 0
        assert await redis_client.exists(cons_dedup) == 0

        # Phase 4: Start fixed handler and verify it receives replay_provenance and succeeds
        captured_provenance: list[dict[str, str]] = []

        def _fixed_factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
            async def fixed(state: HardeningState) -> dict[str, Any]:
                prov = state.get("replay_provenance")
                if isinstance(prov, dict):
                    captured_provenance.append(dict(prov))
                return {"done": True}

            g: StateGraph[Any] = StateGraph(HardeningState)
            g.add_node("fixed", fixed)
            g.add_edge(START, "fixed")
            g.add_edge("fixed", END)
            return g.compile(checkpointer=checkpointer)

        fixed_registry = GraphRegistry()
        fixed_registry.register("hardening", _fixed_factory)
        settings2 = _redis_settings(
            monkeypatch, worker_id=worker2_id, topic=topic, group=group
        )
        worker2 = WorkerService(
            settings2, graph_registry=fixed_registry, enable_probe_server=False
        )
        t2 = asyncio.create_task(worker2.run_forever())
        try:

            async def _replayed_done() -> bool:
                return (
                    len(captured_provenance) == 1
                    and await _pending_count(redis_client, topic, group) == 0
                )

            await _wait_until(
                _replayed_done,
                timeout=15.0,
                description="fixed handler completing replayed event",
            )
        finally:
            worker2.request_shutdown()
            await asyncio.wait_for(t2, timeout=10.0)

        assert captured_provenance[0]["x-replay-of-dlq-id"] == dlq_id
        assert captured_provenance[0]["x-replay-count"] == "1"
        assert captured_provenance[0]["x-replay-lineage"] == dlq_id
        assert captured_provenance[0]["x-replayed-by"] == "oncall-test"
        assert "x-replayed-at" in captured_provenance[0]
        assert await dlq_store.depth(topic) == 0
        assert await _pending_count(redis_client, topic, group) == 0

        # Phase 5: Verify lineage chaining on a second-hop replay (count=2, lineage="id1,id2")
        second_dlq_raw = await redis_client.xadd(
            f"{topic}.dlq",
            {
                "payload": json.dumps(msg.payload),
                "headers": json.dumps(
                    {
                        "dlq_reason": "terminal_error",
                        "dlq_source_topic": topic,
                        "dlq_source_group": group,
                        "x-replay-count": "1",
                        "x-replay-lineage": dlq_id,
                    }
                ),
                "trace_context": "{}",
                "idempotency_key": f"{msg.idempotency_key}-hop2",
                "schema_version": "1.0",
            },
        )
        second_dlq_id = (
            second_dlq_raw.decode("utf-8")
            if isinstance(second_dlq_raw, bytes)
            else str(second_dlq_raw)
        )
        hop2 = await dlq_store.replay_entry(
            topic, second_dlq_id, group=group, keep=False, replayed_by="oncall-bob"
        )
        assert hop2.replay_headers["x-replay-count"] == "2"
        assert hop2.replay_headers["x-replay-lineage"] == f"{dlq_id},{second_dlq_id}"
        assert hop2.deleted_from_dlq is True
    finally:
        await redis_client.delete(
            topic,
            f"{topic}.dlq",
            retry_zset_key(topic, group),
            f"dedup:{topic}:{msg.idempotency_key}",
            dedup_key(group, msg.idempotency_key),
            f"mesh:workers:heartbeat:{worker1_id}",
            f"mesh:workers:heartbeat:{worker2_id}",
        )
        await redis_client.aclose()


@pytest.mark.asyncio
async def test_dedup_ledger_ttl_boundary_skip_before_and_reexecute_after_expiry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Technical Notes boundary: config rejects T_ledger <= W_max; runtime skips before TTL and re-executes after expiry."""
    # 1. Config inequality check: W_max = (1 * 0.1) + 0 = 0.1s -> T_ledger == 0.1s rejected
    with pytest.raises(ValidationError, match="dedup_ledger_ttl_seconds"):
        AppSettings(
            _env_file=None,
            service_name="ttl-boundary-check",
            queue=QueueSettings(
                backend="memory",
                max_deliveries=1,
                visibility_timeout_seconds=0.1,
            ),
            worker=WorkerSettings(
                retry_max_attempts=0,
                dedup_ledger_ttl_seconds=0.1,
            ),
        )

    # 2. Runtime boundary check against real Redis with T_ledger = 0.35s (> W_max = 0.1s)
    run_id = uuid.uuid4().hex[:8]
    topic = f"mesh.test.hardening.ttl.{run_id}"
    group = f"mesh-workers-h-ttl-{run_id}"
    worker_id = f"w-h-ttl-{run_id}"

    exec_count = 0

    def _factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
        async def count_exec(state: HardeningState) -> dict[str, Any]:
            nonlocal exec_count
            exec_count += 1
            return {"done": True}

        g: StateGraph[Any] = StateGraph(HardeningState)
        g.add_node("count_exec", count_exec)
        g.add_edge(START, "count_exec")
        g.add_edge("count_exec", END)
        return g.compile(checkpointer=checkpointer)

    registry = GraphRegistry()
    registry.register("hardening", _factory)
    settings = _redis_settings(
        monkeypatch,
        worker_id=worker_id,
        topic=topic,
        group=group,
        max_concurrency=1,
        max_deliveries=1,
        visibility_timeout_seconds=0.1,
        retry_max_attempts=0,
        dedup_ledger_ttl_seconds=0.35,
    )
    worker = WorkerService(settings, graph_registry=registry, enable_probe_server=False)

    redis_client = Redis.from_url(REDIS_URL)
    queue = RedisStreamQueue(redis_client, dedup_window=0.0)
    msg = wrap(
        _make_alert(
            incident_id=f"unassigned:h-ttl-{run_id}",
            event_id=f"evt-ttl-{run_id}",
        )
    )

    try:
        run_task = asyncio.create_task(worker.run_forever())
        try:
            # Delivery 1: executes and records Redis dedup key with PX=350ms
            await queue.publish(topic, msg)
            await _wait_until(
                lambda: exec_count == 1,
                timeout=15.0,
                description="initial execution completing",
            )

            # Delivery 2 (before TTL expiry): skipped via dedup ledger
            await queue.publish(topic, msg)
            await _wait_until(
                lambda: worker.metrics.dedup_hits_total._value.get() == 1.0,
                timeout=10.0,
                description="duplicate delivery before TTL expiry skipped",
            )
            assert exec_count == 1

            # Wait past the 350ms Redis PX TTL expiry
            await asyncio.sleep(0.5)
            assert await redis_client.exists(dedup_key(group, msg.idempotency_key)) == 0

            # Delivery 3 (after TTL expiry): re-executes because ledger key expired
            await queue.publish(topic, msg)
            await _wait_until(
                lambda: exec_count == 2,
                timeout=15.0,
                description="delivery after TTL expiry re-executing",
            )
            assert worker.metrics.dedup_hits_total._value.get() == 1.0
        finally:
            worker.request_shutdown()
            await asyncio.wait_for(run_task, timeout=10.0)
    finally:
        await redis_client.delete(
            topic,
            f"{topic}.dlq",
            retry_zset_key(topic, group),
            dedup_key(group, msg.idempotency_key),
            f"mesh:workers:heartbeat:{worker_id}",
        )
        await redis_client.aclose()
