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
from redis.asyncio import Redis
from runtime import GraphRegistry
from runtime.examples.toy_graph import make_toy_graph_factory

REDIS_URL = os.environ.get("QUEUE__REDIS_URL", "redis://localhost:6379/0")
POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://irm_user:irm_password@localhost:5432/irm_db"
)
SERVICE_ROOT = Path(__file__).resolve().parents[1]


class CrashProbeState(TypedDict, total=False):
    incident_id: str
    incident_summary: str
    gathered: str
    analysis: str
    summary: str


def build_sigkill_probe_graph(checkpointer: BaseCheckpointSaver[Any]) -> Any:
    """Config-loadable 3-node graph recording per-node counts in Redis for SIGKILL tests."""
    redis_url = os.environ.get(
        "WORKER_TEST_REDIS_URL",
        os.environ.get("QUEUE__REDIS_URL", "redis://localhost:6379/0"),
    )
    prefix = os.environ["WORKER_TEST_KEY_PREFIX"]
    worker_id = os.environ.get("WORKER__WORKER_ID", "unknown")

    async def _incr(incident_id: str, node_name: str) -> None:
        client = Redis.from_url(redis_url)
        try:
            await client.hincrby(f"{prefix}:counts:{incident_id}", node_name, 1)
        finally:
            await client.aclose()

    async def gather(state: CrashProbeState) -> dict[str, Any]:
        incident_id = str(state.get("incident_id", "unknown"))
        await _incr(incident_id, "gather")
        return {"gathered": f"gathered:{incident_id}"}

    async def analyze(state: CrashProbeState) -> dict[str, Any]:
        incident_id = str(state.get("incident_id", "unknown"))
        await _incr(incident_id, "analyze")
        return {"analysis": f"analyzed:{state.get('gathered', '')}"}

    async def summarize(state: CrashProbeState) -> dict[str, Any]:
        incident_id = str(state.get("incident_id", "unknown"))
        client = Redis.from_url(redis_url)
        try:
            # Whichever replica reaches node 3 first claims the victim gate and
            # parks so the test harness can SIGKILL it mid-graph deterministically.
            claimed_victim = await client.set(
                f"{prefix}:victim:{incident_id}",
                worker_id,
                nx=True,
            )
        finally:
            await client.aclose()

        if claimed_victim:
            await asyncio.sleep(60.0)

        await _incr(incident_id, "summarize")
        client = Redis.from_url(redis_url)
        try:
            await client.set(f"{prefix}:done:{incident_id}", worker_id)
        finally:
            await client.aclose()
        return {"summary": f"summary-by:{worker_id}"}

    builder: StateGraph[Any] = StateGraph(CrashProbeState)
    builder.add_node("gather", gather)
    builder.add_node("analyze", analyze)
    builder.add_node("summarize", summarize)
    builder.add_edge(START, "gather")
    builder.add_edge("gather", "analyze")
    builder.add_edge("analyze", "summarize")
    builder.add_edge("summarize", END)
    return builder.compile(checkpointer=checkpointer)


@pytest.fixture(scope="module", autouse=True)
def _ensure_postgres_migrated() -> None:
    upgrade_head(POSTGRES_DSN)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _make_alert(*, incident_id: str, event_id: str) -> AlertReceived:
    now = datetime.now(UTC)
    return AlertReceived(
        event_id=event_id,
        incident_id=incident_id,
        causation_id=f"cause-{event_id}",
        produced_by="integration-test",
        occurred_at=now,
        alertname="HighErrorRate",
        namespace="victim",
        service="checkout",
        fingerprint=f"fp-{event_id}",
        severity=Severity.SEV2,
        fired_at=now,
    )


def _redis_worker_settings(
    monkeypatch: pytest.MonkeyPatch,
    *,
    worker_id: str,
    topic: str,
    group: str,
    max_concurrency: int = 5,
    visibility_timeout_seconds: float = 5.0,
    heartbeat_interval_seconds: float = 0.5,
    heartbeat_ttl_seconds: float = 2.0,
    shutdown_grace_seconds: float = 2.0,
    event_routes: dict[str, str] | None = None,
) -> AppSettings:
    monkeypatch.setenv("POSTGRES_DSN", POSTGRES_DSN)
    return AppSettings(
        _env_file=None,
        service_name="worker-integration-test",
        queue=QueueSettings(
            backend="redis",
            redis_url=REDIS_URL,
            dedup_window_seconds=0.0,
            visibility_timeout_seconds=visibility_timeout_seconds,
            max_deliveries=5,
        ),
        locks=LocksSettings(backend="redis", redis_url=REDIS_URL),
        postgres=PostgresSettings(dsn="POSTGRES_DSN"),  # type: ignore[arg-type]
        runtime=RuntimeSettings(graphs={}),
        worker=WorkerSettings(
            worker_id=worker_id,
            topic=topic,
            consumer_group=group,
            max_concurrency=max_concurrency,
            heartbeat_interval_seconds=heartbeat_interval_seconds,
            heartbeat_ttl_seconds=heartbeat_ttl_seconds,
            shutdown_grace_seconds=shutdown_grace_seconds,
            event_routes=event_routes or {"AlertReceived": "toy"},
            probe_host="127.0.0.1",
            probe_port=_free_port(),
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


async def _decode_hash_counts(redis_client: Redis, key: str) -> dict[str, int]:
    raw: dict[Any, Any] = await redis_client.hgetall(key)
    return {
        (k.decode() if isinstance(k, bytes) else str(k)): int(
            v.decode() if isinstance(v, bytes) else v
        )
        for k, v in raw.items()
    }


@pytest.mark.asyncio
async def test_two_replicas_process_100_messages_exactly_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC #1: 2 replicas, 1 consumer group, 100 messages -> each processed once, XPENDING == 0."""
    from worker.service import WorkerService

    run_id = uuid.uuid4().hex[:8]
    topic = f"mesh.test.ac1.{run_id}"
    group = f"mesh-workers-ac1-{run_id}"
    processed: list[tuple[str, str]] = []

    def _make_fast_registry(worker_label: str) -> GraphRegistry:
        class _FastState(TypedDict, total=False):
            incident_id: str
            done: bool

        def _factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
            async def handle(state: _FastState) -> dict[str, Any]:
                await asyncio.sleep(0.005)
                processed.append((str(state.get("incident_id", "")), worker_label))
                return {"done": True}

            g: StateGraph[Any] = StateGraph(_FastState)
            g.add_node("handle", handle)
            g.add_edge(START, "handle")
            g.add_edge("handle", END)
            return g.compile(checkpointer=checkpointer)

        reg = GraphRegistry()
        reg.register("toy", _factory)
        return reg

    redis_client = Redis.from_url(REDIS_URL)
    queue = RedisStreamQueue(redis_client, dedup_window=0.0)
    try:
        for i in range(100):
            alert = _make_alert(
                incident_id=f"unassigned:ac1-{run_id}-{i}",
                event_id=f"evt-ac1-{run_id}-{i}",
            )
            await queue.publish(topic, wrap(alert))

        w1_settings = _redis_worker_settings(
            monkeypatch, worker_id=f"ac1-a-{run_id}", topic=topic, group=group
        )
        w2_settings = _redis_worker_settings(
            monkeypatch, worker_id=f"ac1-b-{run_id}", topic=topic, group=group
        )
        worker_a = WorkerService(
            w1_settings,
            graph_registry=_make_fast_registry("a"),
            enable_probe_server=False,
        )
        worker_b = WorkerService(
            w2_settings,
            graph_registry=_make_fast_registry("b"),
            enable_probe_server=False,
        )

        t_a = asyncio.create_task(worker_a.run_forever())
        t_b = asyncio.create_task(worker_b.run_forever())
        try:

            async def _all_done_and_acked() -> bool:
                return (
                    len(processed) >= 100
                    and await _pending_count(redis_client, topic, group) == 0
                )

            await _wait_until(
                _all_done_and_acked,
                timeout=30.0,
                description="all 100 messages processed and acked",
            )
        finally:
            worker_a.request_shutdown()
            worker_b.request_shutdown()
            await asyncio.wait_for(asyncio.gather(t_a, t_b), timeout=10.0)

        assert len(processed) == 100
        incident_ids = [inc for inc, _w in processed]
        assert len(set(incident_ids)) == 100

        by_worker_a = sum(1 for _inc, w in processed if w == "a")
        by_worker_b = sum(1 for _inc, w in processed if w == "b")
        assert by_worker_a >= 1
        assert by_worker_b >= 1
        assert await _pending_count(redis_client, topic, group) == 0
    finally:
        await redis_client.delete(topic, f"{topic}.dlq")
        await redis_client.aclose()


@pytest.mark.asyncio
async def test_sigterm_checkpoints_nacks_and_other_worker_resumes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC #2: SIGTERM mid-graph checkpoints nodes 1-2, nacks(requeue=True), Worker B resumes."""
    from worker.service import WorkerService

    run_id = uuid.uuid4().hex[:8]
    topic = f"mesh.test.ac2.{run_id}"
    group = f"mesh-workers-ac2-{run_id}"
    raw_incident_id = f"unassigned:ac2-{run_id}"
    counts_key = f"test:ac2:{run_id}:counts"

    entered_node3 = asyncio.Event()
    never_set = asyncio.Event()
    redis_client = Redis.from_url(REDIS_URL)
    queue = RedisStreamQueue(redis_client, dedup_window=0.0)

    def _make_counted_toy_registry(*, block_node3: bool) -> GraphRegistry:
        class _CountedState(TypedDict, total=False):
            incident_summary: str
            gathered: str
            analysis: str
            summary: str

        def _factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
            async def gather(state: _CountedState) -> dict[str, Any]:
                await redis_client.hincrby(counts_key, "gather", 1)
                return {"gathered": f"gathered:{state.get('incident_summary', '')}"}

            async def analyze(state: _CountedState) -> dict[str, Any]:
                await redis_client.hincrby(counts_key, "analyze", 1)
                return {"analysis": f"analyzed:{state.get('gathered', '')}"}

            async def summarize(state: _CountedState) -> dict[str, Any]:
                if block_node3:
                    entered_node3.set()
                    await never_set.wait()
                await redis_client.hincrby(counts_key, "summarize", 1)
                return {"summary": f"summary:{state.get('analysis', '')}"}

            g: StateGraph[Any] = StateGraph(_CountedState)
            g.add_node("gather", gather)
            g.add_node("analyze", analyze)
            g.add_node("summarize", summarize)
            g.add_edge(START, "gather")
            g.add_edge("gather", "analyze")
            g.add_edge("analyze", "summarize")
            g.add_edge("summarize", END)
            return g.compile(checkpointer=checkpointer)

        reg = GraphRegistry()
        reg.register("toy", _factory)
        return reg

    try:
        await queue.publish(
            topic,
            wrap(
                _make_alert(incident_id=raw_incident_id, event_id=f"evt-ac2-{run_id}")
            ),
        )

        # Worker A completes gather & analyze, then blocks at summarize until SIGTERM drain expires
        settings_a = _redis_worker_settings(
            monkeypatch,
            worker_id=f"ac2-a-{run_id}",
            topic=topic,
            group=group,
            visibility_timeout_seconds=0.5,
            shutdown_grace_seconds=0.3,
        )
        worker_a = WorkerService(
            settings_a,
            graph_registry=_make_counted_toy_registry(block_node3=True),
            enable_probe_server=False,
        )
        task_a = asyncio.create_task(worker_a.run_forever())
        await asyncio.wait_for(entered_node3.wait(), timeout=10.0)

        pre_counts = await _decode_hash_counts(redis_client, counts_key)
        assert pre_counts == {"gather": 1, "analyze": 1}

        worker_a.request_shutdown()
        await asyncio.wait_for(task_a, timeout=10.0)
        assert (
            worker_a.metrics.messages_total.labels(
                outcome="shutdown_nacked"
            )._value.get()
            == 1.0
        )

        # Worker B reclaims after visibility_timeout and resumes from Postgres checkpoint
        settings_b = _redis_worker_settings(
            monkeypatch,
            worker_id=f"ac2-b-{run_id}",
            topic=topic,
            group=group,
            visibility_timeout_seconds=0.5,
            shutdown_grace_seconds=2.0,
        )
        worker_b = WorkerService(
            settings_b,
            graph_registry=_make_counted_toy_registry(block_node3=False),
            enable_probe_server=False,
        )
        task_b = asyncio.create_task(worker_b.run_forever())
        try:

            async def _completed() -> bool:
                counts = await _decode_hash_counts(redis_client, counts_key)
                pending = await _pending_count(redis_client, topic, group)
                return counts.get("summarize", 0) == 1 and pending == 0

            await _wait_until(
                _completed,
                timeout=15.0,
                description="Worker B resume and ack",
            )
        finally:
            worker_b.request_shutdown()
            await asyncio.wait_for(task_b, timeout=10.0)

        final_counts = await _decode_hash_counts(redis_client, counts_key)
        assert final_counts == {"gather": 1, "analyze": 1, "summarize": 1}
        assert (
            worker_b.metrics.messages_total.labels(
                outcome="resumed_completed"
            )._value.get()
            == 1.0
        )
        assert await _pending_count(redis_client, topic, group) == 0
    finally:
        await redis_client.delete(topic, f"{topic}.dlq", counts_key)
        await redis_client.aclose()


@pytest.mark.asyncio
async def test_semaphore_cap_5_respected_under_200_message_flood(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC #3: 200-message flood with cap 5 -> all 200 complete, gauge reaches 5 and never exceeds 5."""
    from worker.service import WorkerService

    run_id = uuid.uuid4().hex[:8]
    topic = f"mesh.test.ac3.{run_id}"
    group = f"mesh-workers-ac3-{run_id}"
    observed_gauge_values: list[float] = []
    completed = 0

    settings = _redis_worker_settings(
        monkeypatch,
        worker_id=f"ac3-{run_id}",
        topic=topic,
        group=group,
        max_concurrency=5,
    )
    registry = GraphRegistry()
    worker_ref: list[WorkerService] = []

    def _flood_factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
        async def work(state: CrashProbeState) -> dict[str, Any]:
            nonlocal completed
            gauge_val = float(worker_ref[0].metrics.active_runs._value.get())
            observed_gauge_values.append(gauge_val)
            await asyncio.sleep(0.02)
            completed += 1
            return {"summary": str(state.get("incident_id", "ok"))}

        g: StateGraph[Any] = StateGraph(CrashProbeState)
        g.add_node("work", work)
        g.add_edge(START, "work")
        g.add_edge("work", END)
        return g.compile(checkpointer=checkpointer)

    registry.register("toy", _flood_factory)
    worker = WorkerService(
        settings,
        graph_registry=registry,
        enable_probe_server=False,
    )
    worker_ref.append(worker)

    redis_client = Redis.from_url(REDIS_URL)
    queue = RedisStreamQueue(redis_client, dedup_window=0.0)
    try:
        for i in range(200):
            await queue.publish(
                topic,
                wrap(
                    _make_alert(
                        incident_id=f"unassigned:ac3-{run_id}-{i}",
                        event_id=f"evt-ac3-{run_id}-{i}",
                    )
                ),
            )

        run_task = asyncio.create_task(worker.run_forever())
        try:

            async def _all_200_done_and_acked() -> bool:
                return (
                    completed == 200
                    and await _pending_count(redis_client, topic, group) == 0
                )

            await _wait_until(
                _all_200_done_and_acked,
                timeout=30.0,
                description="all 200 flood messages processed and acked",
            )
        finally:
            worker.request_shutdown()
            await asyncio.wait_for(run_task, timeout=10.0)

        assert completed == 200
        assert len(observed_gauge_values) == 200
        assert max(observed_gauge_values) == 5.0
        assert all(val <= 5.0 for val in observed_gauge_values)
        assert worker.metrics.peak_active_runs == 5
        assert worker.metrics.active_runs._value.get() == 0.0
        assert await _pending_count(redis_client, topic, group) == 0
    finally:
        await redis_client.delete(topic, f"{topic}.dlq")
        await redis_client.aclose()


@pytest.mark.asyncio
async def test_sigkill_redelivers_to_surviving_worker_and_heartbeat_expires() -> None:
    """AC #4 + AC #5: Real OS SIGKILL mid-graph -> surviving worker resumes from checkpoint; killed worker expires from mesh workers ls."""
    from worker.cli import list_workers_from_redis

    run_id = uuid.uuid4().hex[:8]
    topic = f"mesh.test.ac45.{run_id}"
    group = f"mesh-workers-ac45-{run_id}"
    prefix = f"test:ac45:{run_id}"
    raw_incident_id = f"unassigned:ac45-{run_id}"
    sanitized_id = f"unassigned-ac45-{run_id}"
    worker_a_id = f"worker-a-{run_id}"
    worker_b_id = f"worker-b-{run_id}"
    port_a = _free_port()
    port_b = _free_port()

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
                "QUEUE__VISIBILITY_TIMEOUT_SECONDS": "1.5",
                "LOCKS__BACKEND": "redis",
                "LOCKS__REDIS_URL": REDIS_URL,
                "POSTGRES__DSN": "POSTGRES_DSN",
                "POSTGRES_DSN": POSTGRES_DSN,
                "RUNTIME__GRAPHS": json.dumps(
                    {
                        "crash_probe": (
                            "tests.test_worker_integration:build_sigkill_probe_graph"
                        )
                    }
                ),
                "WORKER__WORKER_ID": worker_id,
                "WORKER__TOPIC": topic,
                "WORKER__CONSUMER_GROUP": group,
                "WORKER__MAX_CONCURRENCY": "2",
                "WORKER__HEARTBEAT_INTERVAL_SECONDS": "0.3",
                "WORKER__HEARTBEAT_TTL_SECONDS": "1.2",
                "WORKER__SHUTDOWN_GRACE_SECONDS": "2.0",
                "WORKER__EVENT_ROUTES": json.dumps({"AlertReceived": "crash_probe"}),
                "WORKER__PROBE_HOST": "127.0.0.1",
                "WORKER__PROBE_PORT": str(probe_port),
                "WORKER_TEST_REDIS_URL": REDIS_URL,
                "WORKER_TEST_KEY_PREFIX": prefix,
            }
        )
        return env

    def _run_workers_ls() -> list[dict[str, Any]]:
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "worker.cli",
                "workers",
                "ls",
                "--redis-url",
                REDIS_URL,
                "--json",
            ],
            check=True,
            capture_output=True,
            text=True,
            cwd=str(SERVICE_ROOT),
        )
        return list(json.loads(proc.stdout))

    redis_client = Redis.from_url(REDIS_URL)
    queue = RedisStreamQueue(redis_client, dedup_window=0.0)
    proc_a: asyncio.subprocess.Process | None = None
    proc_b: asyncio.subprocess.Process | None = None

    try:
        # 1. Start BOTH identical worker replicas and wait for their probes to report ready
        proc_a = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "worker.main",
            env=_subprocess_env(worker_id=worker_a_id, probe_port=port_a),
            cwd=str(SERVICE_ROOT),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        proc_b = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "worker.main",
            env=_subprocess_env(worker_id=worker_b_id, probe_port=port_b),
            cwd=str(SERVICE_ROOT),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        await asyncio.gather(
            _wait_for_probe(port_a, timeout=15.0),
            _wait_for_probe(port_b, timeout=15.0),
        )

        # Verify both replicas appear live in `mesh workers ls --json` and RedisHeartbeatStore
        listed_before = _run_workers_ls()
        listed_ids_before = {item["worker_id"] for item in listed_before}
        assert worker_a_id in listed_ids_before
        assert worker_b_id in listed_ids_before
        in_proc_records = await list_workers_from_redis(REDIS_URL)
        assert {r.worker_id for r in in_proc_records} >= {worker_a_id, worker_b_id}

        # 2. Publish 1 AlertReceived; whichever replica picks it up checkpoints nodes 1 & 2 and parks in node 3
        await queue.publish(
            topic,
            wrap(
                _make_alert(incident_id=raw_incident_id, event_id=f"evt-ac45-{run_id}")
            ),
        )
        victim_key = f"{prefix}:victim:{sanitized_id}"
        done_key = f"{prefix}:done:{sanitized_id}"
        counts_key = f"{prefix}:counts:{sanitized_id}"

        await _wait_until(
            lambda: redis_client.exists(victim_key),
            timeout=15.0,
            description="first worker entering node 3 after checkpointing nodes 1 & 2",
        )
        raw_victim = await redis_client.get(victim_key)
        assert raw_victim is not None
        victim_id = (
            raw_victim.decode("utf-8")
            if isinstance(raw_victim, bytes)
            else str(raw_victim)
        )
        assert victim_id in {worker_a_id, worker_b_id}
        survivor_id = worker_b_id if victim_id == worker_a_id else worker_a_id
        victim_proc = proc_a if victim_id == worker_a_id else proc_b
        survivor_proc = proc_b if victim_id == worker_a_id else proc_a

        assert await _decode_hash_counts(redis_client, counts_key) == {
            "gather": 1,
            "analyze": 1,
        }
        assert await redis_client.exists(done_key) == 0

        # 3. SIGKILL (kill -9) the active worker mid-graph!
        os.kill(victim_proc.pid, signal.SIGKILL)
        exit_code = await asyncio.wait_for(victim_proc.wait(), timeout=5.0)
        assert exit_code == -signal.SIGKILL

        # 4. Surviving replica reclaims after visibility_timeout and resumes from Postgres checkpoint
        async def _taken_over_and_acked() -> bool:
            done_val = await redis_client.get(done_key)
            pending = await _pending_count(redis_client, topic, group)
            return done_val is not None and pending == 0

        await _wait_until(
            _taken_over_and_acked,
            timeout=15.0,
            description="surviving worker reclaiming and completing resumed graph",
        )

        raw_done = await redis_client.get(done_key)
        assert raw_done is not None
        done_str = (
            raw_done.decode("utf-8") if isinstance(raw_done, bytes) else str(raw_done)
        )
        assert done_str == survivor_id
        assert await _decode_hash_counts(redis_client, counts_key) == {
            "gather": 1,
            "analyze": 1,
            "summarize": 1,
        }
        assert await _pending_count(redis_client, topic, group) == 0

        # 5. Wait past heartbeat_ttl_seconds and verify killed worker drops off `mesh workers ls`
        async def _victim_expired() -> bool:
            ids = {item["worker_id"] for item in _run_workers_ls()}
            return survivor_id in ids and victim_id not in ids

        await _wait_until(
            _victim_expired,
            timeout=5.0,
            interval=0.2,
            description="killed worker heartbeat TTL expiry",
        )

        # 6. Cleanly SIGTERM surviving worker and confirm clean exit + immediate heartbeat removal
        survivor_proc.send_signal(signal.SIGTERM)
        assert await asyncio.wait_for(survivor_proc.wait(), timeout=10.0) == 0
        listed_after_stop = {item["worker_id"] for item in _run_workers_ls()}
        assert survivor_id not in listed_after_stop
    finally:
        for proc in (proc_a, proc_b):
            if proc is not None and proc.returncode is None:
                with suppress(Exception):
                    os.kill(proc.pid, signal.SIGKILL)
                    await asyncio.wait_for(proc.wait(), timeout=5.0)
        await redis_client.delete(
            topic,
            f"{topic}.dlq",
            f"{prefix}:victim:{sanitized_id}",
            f"{prefix}:done:{sanitized_id}",
            f"{prefix}:counts:{sanitized_id}",
            f"mesh:workers:heartbeat:{worker_a_id}",
            f"mesh:workers:heartbeat:{worker_b_id}",
        )
        await redis_client.aclose()


def test_toy_graph_factory_smoke_importable() -> None:
    """Sanity check that runtime's default toy graph factory remains importable."""
    assert callable(make_toy_graph_factory)
