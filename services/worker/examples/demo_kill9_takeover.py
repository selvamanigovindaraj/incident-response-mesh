"""Standalone 2-subprocess SIGKILL (kill -9) takeover & `mesh workers ls` TTL demo.

Usage (requires Compose Redis + Postgres running via `make deps-up`):
    cd services/worker && uv run python examples/demo_kill9_takeover.py
"""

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
from adapters.redis_queue import RedisStreamQueue
from db.migrate import upgrade_head
from domain.incident import Severity
from events import AlertReceived, wrap
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from redis.asyncio import Redis

REDIS_URL = os.environ.get("QUEUE__REDIS_URL", "redis://localhost:6379/0")
POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://irm_user:irm_password@localhost:5432/irm_db"
)
SERVICE_ROOT = Path(__file__).resolve().parents[1]


class DemoState(TypedDict, total=False):
    incident_id: str
    incident_summary: str
    gathered: str
    analysis: str
    summary: str


def build_demo_graph(checkpointer: BaseCheckpointSaver[Any]) -> Any:
    """3-node demo graph (gather -> analyze -> summarize) storing per-node counts in Redis."""
    redis_url = os.environ.get("DEMO_REDIS_URL", REDIS_URL)
    prefix = os.environ["DEMO_KEY_PREFIX"]
    worker_id = os.environ.get("WORKER__WORKER_ID", "unknown")

    async def _record(incident_id: str, node: str) -> None:
        client = Redis.from_url(redis_url)
        try:
            await client.hincrby(f"{prefix}:counts:{incident_id}", node, 1)
        finally:
            await client.aclose()

    async def gather(state: DemoState) -> dict[str, Any]:
        incident_id = str(state.get("incident_id", "unknown"))
        await _record(incident_id, "gather")
        return {"gathered": f"signals-for-{incident_id}"}

    async def analyze(state: DemoState) -> dict[str, Any]:
        incident_id = str(state.get("incident_id", "unknown"))
        await _record(incident_id, "analyze")
        return {"analysis": f"oom-root-cause-for-{state.get('gathered', '')}"}

    async def summarize(state: DemoState) -> dict[str, Any]:
        incident_id = str(state.get("incident_id", "unknown"))
        client = Redis.from_url(redis_url)
        try:
            claimed_victim = await client.set(
                f"{prefix}:victim:{incident_id}",
                worker_id,
                nx=True,
            )
        finally:
            await client.aclose()

        if claimed_victim:
            await asyncio.sleep(60.0)

        await _record(incident_id, "summarize")
        client = Redis.from_url(redis_url)
        try:
            await client.set(f"{prefix}:done:{incident_id}", worker_id)
        finally:
            await client.aclose()
        return {"summary": f"resolved-by-{worker_id}"}

    builder: StateGraph[Any] = StateGraph(DemoState)
    builder.add_node("gather", gather)
    builder.add_node("analyze", analyze)
    builder.add_node("summarize", summarize)
    builder.add_edge(START, "gather")
    builder.add_edge("gather", "analyze")
    builder.add_edge("analyze", "summarize")
    builder.add_edge("summarize", END)
    return builder.compile(checkpointer=checkpointer)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _print_workers_ls(label: str) -> list[dict[str, Any]]:
    print(f"\n=== mesh workers ls ({label}) ===")
    table_proc = subprocess.run(
        [sys.executable, "-m", "worker.cli", "workers", "ls", "--redis-url", REDIS_URL],
        check=True,
        capture_output=True,
        text=True,
        cwd=str(SERVICE_ROOT),
    )
    print(table_proc.stdout.strip())

    json_proc = subprocess.run(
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
    return list(json.loads(json_proc.stdout))


async def _wait_for_probe(port: int, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    async with httpx.AsyncClient(timeout=1.0) as client:
        while time.monotonic() < deadline:
            with suppress(httpx.HTTPError):
                res = await client.get(f"http://127.0.0.1:{port}/readyz")
                if res.status_code == 200:
                    return
            await asyncio.sleep(0.1)
    raise RuntimeError(f"Worker probe on port {port} did not become ready")


async def _decode_counts(redis_client: Redis, key: str) -> dict[str, int]:
    raw: dict[Any, Any] = await redis_client.hgetall(key)
    return {
        (k.decode() if isinstance(k, bytes) else str(k)): int(
            v.decode() if isinstance(v, bytes) else v
        )
        for k, v in raw.items()
    }


async def run_demo() -> None:
    upgrade_head(POSTGRES_DSN)

    run_id = uuid.uuid4().hex[:8]
    topic = f"mesh.demo.kill9.{run_id}"
    group = f"mesh-demo-workers-{run_id}"
    prefix = f"demo:kill9:{run_id}"
    raw_incident_id = f"unassigned:demo-{run_id}"
    sanitized_id = f"unassigned-demo-{run_id}"
    worker_a_id = f"demo-worker-a-{run_id}"
    worker_b_id = f"demo-worker-b-{run_id}"
    port_a = _free_port()
    port_b = _free_port()

    def _env(*, worker_id: str, port: int) -> dict[str, str]:
        env = dict(os.environ)
        existing = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = (
            f"{SERVICE_ROOT}{os.pathsep}{existing}" if existing else str(SERVICE_ROOT)
        )
        env.update(
            {
                "APP_ENV": "ci",
                "QUEUE__BACKEND": "redis",
                "QUEUE__REDIS_URL": REDIS_URL,
                "QUEUE__DEDUP_WINDOW_SECONDS": "0",
                "QUEUE__VISIBILITY_TIMEOUT_SECONDS": "2.0",
                "LOCKS__BACKEND": "redis",
                "LOCKS__REDIS_URL": REDIS_URL,
                "POSTGRES__DSN": "POSTGRES_DSN",
                "POSTGRES_DSN": POSTGRES_DSN,
                "RUNTIME__GRAPHS": json.dumps(
                    {"demo": "examples.demo_kill9_takeover:build_demo_graph"}
                ),
                "WORKER__WORKER_ID": worker_id,
                "WORKER__TOPIC": topic,
                "WORKER__CONSUMER_GROUP": group,
                "WORKER__MAX_CONCURRENCY": "2",
                "WORKER__HEARTBEAT_INTERVAL_SECONDS": "0.5",
                "WORKER__HEARTBEAT_TTL_SECONDS": "2.0",
                "WORKER__SHUTDOWN_GRACE_SECONDS": "2.0",
                "WORKER__EVENT_ROUTES": json.dumps({"AlertReceived": "demo"}),
                "WORKER__PROBE_HOST": "127.0.0.1",
                "WORKER__PROBE_PORT": str(port),
                "DEMO_REDIS_URL": REDIS_URL,
                "DEMO_KEY_PREFIX": prefix,
            }
        )
        return env

    redis_client = Redis.from_url(REDIS_URL)
    queue = RedisStreamQueue(redis_client, dedup_window=0.0)
    proc_a: asyncio.subprocess.Process | None = None
    proc_b: asyncio.subprocess.Process | None = None

    victim_key = f"{prefix}:victim:{sanitized_id}"
    done_key = f"{prefix}:done:{sanitized_id}"
    counts_key = f"{prefix}:counts:{sanitized_id}"

    try:
        print(
            f"Starting 2 identical worker replicas: {worker_a_id} (:{port_a}) "
            f"and {worker_b_id} (:{port_b})..."
        )
        proc_a = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "worker.main",
            env=_env(worker_id=worker_a_id, port=port_a),
            cwd=str(SERVICE_ROOT),
        )
        proc_b = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "worker.main",
            env=_env(worker_id=worker_b_id, port=port_b),
            cwd=str(SERVICE_ROOT),
        )
        await asyncio.gather(_wait_for_probe(port_a), _wait_for_probe(port_b))

        before = _print_workers_ls("before kill -9")
        assert {w["worker_id"] for w in before} >= {worker_a_id, worker_b_id}

        now = datetime.now(UTC)
        event = AlertReceived(
            event_id=f"evt-demo-{run_id}",
            incident_id=raw_incident_id,
            causation_id=f"cause-demo-{run_id}",
            produced_by="demo-script",
            occurred_at=now,
            alertname="PodOOMKilled",
            namespace="victim",
            service="checkout",
            fingerprint=f"fp-demo-{run_id}",
            severity=Severity.SEV1,
            fired_at=now,
        )
        await queue.publish(topic, wrap(event))
        print(f"\nPublished AlertReceived incident_id={raw_incident_id} onto {topic}")

        deadline = time.monotonic() + 15.0
        while not await redis_client.exists(victim_key):
            if time.monotonic() > deadline:
                raise RuntimeError(
                    "Timed out waiting for active worker to enter node 3"
                )
            await asyncio.sleep(0.05)

        raw_victim = await redis_client.get(victim_key)
        victim_id = (
            raw_victim.decode("utf-8")
            if isinstance(raw_victim, bytes)
            else str(raw_victim or "")
        )
        survivor_id = worker_b_id if victim_id == worker_a_id else worker_a_id
        victim_proc = proc_a if victim_id == worker_a_id else proc_b

        pre_counts = await _decode_counts(redis_client, counts_key)
        print(
            f"Active worker '{victim_id}' checkpointed nodes 1 & 2 in Postgres and "
            f"entered node 3: node_counts={pre_counts}"
        )

        print(
            f"\nSending SIGKILL (kill -9) to '{victim_id}' (pid={victim_proc.pid})..."
        )
        os.kill(victim_proc.pid, signal.SIGKILL)
        rc = await asyncio.wait_for(victim_proc.wait(), timeout=5.0)
        print(f"Worker '{victim_id}' terminated with exit code {rc} (SIGKILL)")

        deadline = time.monotonic() + 15.0
        while True:
            done_val = await redis_client.get(done_key)
            pending = int((await redis_client.xpending(topic, group))["pending"])
            if done_val is not None and pending == 0:
                break
            if time.monotonic() > deadline:
                raise RuntimeError("Timed out waiting for surviving worker takeover")
            await asyncio.sleep(0.1)

        final_counts = await _decode_counts(redis_client, counts_key)
        raw_completer = await redis_client.get(done_key)
        completer = (
            raw_completer.decode("utf-8")
            if isinstance(raw_completer, bytes)
            else str(raw_completer or "")
        )
        print(
            f"\nSurviving worker '{completer}' reclaimed PEL entry, resumed from Postgres "
            f"checkpoint at node 3, and acked!\n"
            f"Final node execution counts: {final_counts} (XPENDING=0)"
        )
        assert completer == survivor_id
        assert final_counts == {"gather": 1, "analyze": 1, "summarize": 1}

        print(
            f"\nWaiting 2.5s for killed '{victim_id}' Redis heartbeat TTL to expire..."
        )
        await asyncio.sleep(2.5)
        after = _print_workers_ls("after TTL expiry")
        after_ids = {w["worker_id"] for w in after}
        assert survivor_id in after_ids
        assert victim_id not in after_ids

        print(
            "\nVerified: The ack-after-completion + checkpoint-resume combination "
            "means at-least-once delivery with effectively-once graph progress."
        )
    finally:
        for proc in (proc_a, proc_b):
            if proc is not None and proc.returncode is None:
                with suppress(Exception):
                    proc.send_signal(signal.SIGTERM)
                    await asyncio.wait_for(proc.wait(), timeout=5.0)
                if proc.returncode is None:
                    with suppress(Exception):
                        os.kill(proc.pid, signal.SIGKILL)
                        await asyncio.wait_for(proc.wait(), timeout=5.0)
        await redis_client.delete(
            topic,
            f"{topic}.dlq",
            victim_key,
            done_key,
            counts_key,
            f"mesh:workers:heartbeat:{worker_a_id}",
            f"mesh:workers:heartbeat:{worker_b_id}",
        )
        await redis_client.aclose()


def main() -> None:
    asyncio.run(run_demo())


if __name__ == "__main__":
    main()
