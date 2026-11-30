from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from adapters.registry import AdapterRegistry
from config.settings import (
    AppSettings,
    LocksSettings,
    PostgresSettings,
    QueueSettings,
    WorkerSettings,
)
from domain.incident import Severity
from events import AlertReceived, IncidentCreated, wrap
from ports.types import Message
from runtime import ErrorKind, RunError, RunResult, RunStatus, make_thread_id

from worker import cli
from worker.heartbeat import HeartbeatRecord, InMemoryHeartbeatStore, heartbeat_key
from worker.metrics import WorkerMetrics
from worker.probe import create_probe_app
from worker.router import EventRouter, sanitize_incident_id
from worker.service import WorkerService


def _make_alert(
    *,
    incident_id: str = "unassigned:fp-abc123",
    event_id: str = "evt-1",
    fingerprint: str = "fp-abc123",
) -> AlertReceived:
    now = datetime.now(UTC)
    return AlertReceived(
        event_id=event_id,
        incident_id=incident_id,
        causation_id="cause-1",
        produced_by="ingestor",
        occurred_at=now,
        alertname="PodCrashLooping",
        namespace="victim",
        service="checkout",
        fingerprint=fingerprint,
        severity=Severity.SEV2,
        fired_at=now,
    )


def _memory_settings(**worker_overrides: Any) -> AppSettings:
    return AppSettings(
        _env_file=None,
        service_name="worker-unit-test",
        queue=QueueSettings(backend="memory", dedup_window_seconds=0.0),
        locks=LocksSettings(backend="memory"),
        postgres=PostgresSettings(dsn=None),
        worker=WorkerSettings(**worker_overrides),
    )


@dataclass
class _FakeStateSnapshot:
    next: tuple[str, ...] = ()


class _FakeRunner:
    def __init__(
        self,
        *,
        result: RunResult | None = None,
        state_next: tuple[str, ...] = (),
        healthy: bool = True,
        block_event: asyncio.Event | None = None,
        entered_event: asyncio.Event | None = None,
    ) -> None:
        self.result = result
        self.state_next = state_next
        self.healthy = healthy
        self.block_event = block_event
        self.entered_event = entered_event
        self.run_calls: list[tuple[str, str, dict[str, Any]]] = []
        self.resume_calls: list[tuple[str, str]] = []
        self.started = False
        self.stopped = False

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def check_health(self) -> bool:
        return self.healthy

    async def get_state(self, incident_id: str, graph_name: str) -> Any:
        return _FakeStateSnapshot(next=self.state_next)

    async def run(
        self,
        incident_id: str,
        graph_name: str,
        input_state: Mapping[str, Any],
        *,
        recursion_limit: int | None = None,
    ) -> RunResult:
        self.run_calls.append((incident_id, graph_name, dict(input_state)))
        if self.entered_event is not None:
            self.entered_event.set()
        if self.block_event is not None:
            await self.block_event.wait()
        if self.result is not None:
            return self.result
        return RunResult(
            status=RunStatus.COMPLETED,
            thread_id=make_thread_id(incident_id, graph_name),
            incident_id=incident_id,
            graph_name=graph_name,
            total_duration_ms=1.0,
        )

    async def resume(
        self,
        incident_id: str,
        graph_name: str,
        *,
        resume_value: Any = None,
        recursion_limit: int | None = None,
    ) -> RunResult:
        self.resume_calls.append((incident_id, graph_name))
        if self.result is not None:
            return self.result
        return RunResult(
            status=RunStatus.COMPLETED,
            thread_id=make_thread_id(incident_id, graph_name),
            incident_id=incident_id,
            graph_name=graph_name,
            total_duration_ms=1.0,
        )


def test_sanitize_incident_id_and_event_router() -> None:
    assert sanitize_incident_id("unassigned:fp-123") == "unassigned-fp-123"
    assert sanitize_incident_id("  inc:a:b  ") == "inc-a-b"
    assert make_thread_id(sanitize_incident_id("unassigned:fp-123"), "toy") == (
        "incident:unassigned-fp-123:toy"
    )

    with pytest.raises(ValueError, match="non-empty"):
        sanitize_incident_id("   ")

    router = EventRouter({"AlertReceived": "toy", "IncidentCreated": "triage"})
    alert = _make_alert(incident_id="unassigned:fp-999")
    routed = router.route(alert)
    assert routed is not None
    assert routed.incident_id == "unassigned-fp-999"
    assert routed.graph_name == "toy"
    assert routed.input_state["raw_incident_id"] == "unassigned:fp-999"
    assert routed.input_state["alertname"] == "PodCrashLooping"
    assert "PodCrashLooping" in routed.input_state["incident_summary"]

    created = IncidentCreated(
        event_id="evt-2",
        incident_id="inc-42",
        causation_id="cause-2",
        produced_by="correlator",
        occurred_at=datetime.now(UTC),
        fingerprint="fp-999",
        severity=Severity.SEV2,
        source_alert_count=2,
    )
    routed_created = router.route(created)
    assert routed_created is not None
    assert routed_created.graph_name == "triage"
    assert routed_created.input_state["incident_summary"] == (
        "IncidentCreated for inc-42"
    )

    unrouted_router = EventRouter({"OtherEvent": "other"})
    assert unrouted_router.route(alert) is None


def test_worker_metrics_tracking_and_render() -> None:
    metrics = WorkerMetrics(max_concurrency=5)
    assert metrics.current_active_runs == 0
    assert metrics.peak_active_runs == 0

    assert metrics.on_run_start() == 1
    assert metrics.on_run_start() == 2
    assert metrics.peak_active_runs == 2
    assert metrics.on_run_end() == 1
    assert metrics.peak_active_runs == 2
    assert metrics.on_run_end() == 0
    assert metrics.on_run_end() == 0

    metrics.record_message("completed")
    metrics.record_heartbeat("ok")
    body, content_type = metrics.render()
    text = body.decode("utf-8")
    assert "text/plain" in content_type
    assert "worker_active_runs 0.0" in text
    assert "worker_max_concurrent_runs 5.0" in text
    assert 'worker_messages_total{outcome="completed"} 1.0' in text
    assert 'worker_heartbeats_total{outcome="ok"} 1.0' in text


@pytest.mark.asyncio
async def test_in_memory_heartbeat_store_lifecycle() -> None:
    assert heartbeat_key("w-1") == "mesh:workers:heartbeat:w-1"
    store = InMemoryHeartbeatStore()
    now = datetime.now(UTC)
    rec = HeartbeatRecord(
        worker_id="w-1",
        hostname="host-1",
        topic="mesh.alerts.v1",
        group="mesh-workers",
        active_runs=2,
        max_concurrency=5,
        started_at=now,
        last_seen=now,
    )
    await store.publish(rec, ttl_seconds=0.05)
    workers = await store.list_workers()
    assert len(workers) == 1
    assert workers[0].worker_id == "w-1"

    await asyncio.sleep(0.08)
    assert await store.list_workers() == []

    await store.publish(rec, ttl_seconds=5.0)
    await store.delete("w-1")
    assert await store.list_workers() == []


def test_worker_service_uses_redis_only_adapter_registry() -> None:
    settings = AppSettings(
        _env_file=None,
        service_name="worker-pool-check",
        queue=QueueSettings(backend="memory"),
        locks=LocksSettings(backend="memory"),
        postgres=PostgresSettings(dsn="POSTGRES_DSN"),  # type: ignore[arg-type]
    )
    service = WorkerService(settings, enable_probe_server=False)
    assert service._adapter_registry._settings.postgres.dsn is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("scenario", "expected_ack", "expected_nack", "expected_outcome"),
    [
        ("completed", 1, None, "completed"),
        ("resumed", 1, None, "resumed_completed"),
        ("interrupted", 1, None, "interrupted"),
        ("terminal", 0, False, "terminal_error"),
        ("retryable", 0, True, "retryable_error"),
        ("poison", 0, False, "invalid_message"),
        ("unrouted", 1, None, "unrouted"),
    ],
)
async def test_worker_ack_nack_matrix(
    scenario: str,
    expected_ack: int,
    expected_nack: bool | None,
    expected_outcome: str,
) -> None:
    settings = _memory_settings(
        worker_id=f"w-{scenario}",
        heartbeat_interval_seconds=0.2,
        heartbeat_ttl_seconds=1.0,
        event_routes={"AlertReceived": "toy"},
    )
    adapter_registry = AdapterRegistry(settings)
    await adapter_registry.start()

    state_next: tuple[str, ...] = ("summarize",) if scenario == "resumed" else ()
    result: RunResult | None = None
    if scenario == "interrupted":
        result = RunResult(
            status=RunStatus.INTERRUPTED,
            thread_id="incident:unassigned-fp-abc123:toy",
            incident_id="unassigned-fp-abc123",
            graph_name="toy",
            total_duration_ms=1.0,
        )
    elif scenario == "terminal":
        result = RunResult(
            status=RunStatus.FAILED,
            thread_id="incident:unassigned-fp-abc123:toy",
            incident_id="unassigned-fp-abc123",
            graph_name="toy",
            total_duration_ms=1.0,
            error=RunError(
                kind=ErrorKind.TERMINAL,
                error_type="ValueError",
                message="bad input",
            ),
        )
    elif scenario == "retryable":
        result = RunResult(
            status=RunStatus.FAILED,
            thread_id="incident:unassigned-fp-abc123:toy",
            incident_id="unassigned-fp-abc123",
            graph_name="toy",
            total_duration_ms=1.0,
            error=RunError(
                kind=ErrorKind.RETRYABLE,
                error_type="TimeoutError",
                message="transient",
            ),
        )

    runner = _FakeRunner(result=result, state_next=state_next)
    service = WorkerService(
        settings,
        adapter_registry=adapter_registry,
        runner=runner,
        heartbeat_store=InMemoryHeartbeatStore(),
        enable_probe_server=False,
    )

    queue = adapter_registry.get_queue()
    ack_spy = AsyncMock(wraps=queue.ack)
    nack_spy = AsyncMock(wraps=queue.nack)
    queue.ack = ack_spy  # type: ignore[method-assign]
    queue.nack = nack_spy  # type: ignore[method-assign]

    if scenario == "poison":
        msg = Message(
            payload={"bad": "payload"},
            headers={},
            trace_context={},
            idempotency_key="poison-1",
            schema_version="1.0",
        )
    elif scenario == "unrouted":
        created = IncidentCreated(
            event_id="evt-unrouted",
            incident_id="inc-unrouted",
            causation_id="c-1",
            produced_by="correlator",
            occurred_at=datetime.now(UTC),
            fingerprint="fp-unrouted",
            severity=Severity.SEV4,
            source_alert_count=1,
        )
        msg = wrap(created)
    else:
        msg = wrap(_make_alert())

    await service.start()
    try:
        await service._semaphore.acquire()
        await service._handle_message(msg)
    finally:
        await service.stop()
        await adapter_registry.stop()

    assert ack_spy.call_count == expected_ack
    if expected_nack is None:
        assert nack_spy.call_count == 0
    else:
        assert nack_spy.call_count == 1
        assert nack_spy.call_args.kwargs.get("requeue") is expected_nack

    if scenario == "resumed":
        assert len(runner.resume_calls) == 1
        assert len(runner.run_calls) == 0
    elif scenario in {"completed", "interrupted", "terminal", "retryable"}:
        assert len(runner.run_calls) == 1
        assert len(runner.resume_calls) == 0

    metric_value = service.metrics.messages_total.labels(
        outcome=expected_outcome
    )._value.get()
    assert metric_value == 1.0
    assert service.active_runs == 0


@pytest.mark.asyncio
async def test_shutdown_deadline_cancels_and_nacks_requeue_true() -> None:
    settings = _memory_settings(
        worker_id="w-drain",
        shutdown_grace_seconds=0.1,
        heartbeat_interval_seconds=0.2,
        heartbeat_ttl_seconds=1.0,
    )
    adapter_registry = AdapterRegistry(settings)
    await adapter_registry.start()
    queue = adapter_registry.get_queue()
    nack_spy = AsyncMock(wraps=queue.nack)
    queue.nack = nack_spy  # type: ignore[method-assign]

    entered = asyncio.Event()
    blocker = asyncio.Event()
    runner = _FakeRunner(block_event=blocker, entered_event=entered)
    hb_store = InMemoryHeartbeatStore()
    service = WorkerService(
        settings,
        adapter_registry=adapter_registry,
        runner=runner,
        heartbeat_store=hb_store,
        enable_probe_server=False,
    )

    await queue.publish(settings.worker.topic, wrap(_make_alert()))
    run_task = asyncio.create_task(service.run_forever())
    await asyncio.wait_for(entered.wait(), timeout=3.0)

    service.request_shutdown()
    await asyncio.wait_for(run_task, timeout=3.0)
    await adapter_registry.stop()

    assert nack_spy.call_count == 1
    assert nack_spy.call_args.kwargs.get("requeue") is True
    assert (
        service.metrics.messages_total.labels(outcome="shutdown_nacked")._value.get()
        == 1.0
    )
    # Clean shutdown deleted the worker's own heartbeat
    assert await hb_store.list_workers() == []


@pytest.mark.asyncio
async def test_probe_healthz_readyz_and_metrics() -> None:
    settings = _memory_settings(
        worker_id="w-probe",
        heartbeat_interval_seconds=0.5,
        heartbeat_ttl_seconds=2.0,
    )
    adapter_registry = AdapterRegistry(settings)
    await adapter_registry.start()
    runner = _FakeRunner(healthy=True)
    service = WorkerService(
        settings,
        adapter_registry=adapter_registry,
        runner=runner,
        heartbeat_store=InMemoryHeartbeatStore(),
        enable_probe_server=False,
    )
    app = create_probe_app(service)
    transport = httpx.ASGITransport(app=app)

    async with httpx.AsyncClient(
        transport=transport, base_url="http://testserver"
    ) as client:
        # Before first heartbeat -> 503 on both /healthz and /readyz
        res = await client.get("/healthz")
        assert res.status_code == 503
        assert res.json()["status"] == "stale_heartbeat"

        res = await client.get("/readyz")
        assert res.status_code == 503

        await service.start()
        try:
            # Fresh heartbeat + healthy dependencies -> 200
            res = await client.get("/healthz")
            assert res.status_code == 200
            assert res.json()["status"] == "ok"
            assert res.json()["worker_id"] == "w-probe"

            res = await client.get("/readyz")
            assert res.status_code == 200
            assert res.json()["status"] == "ready"

            # Metrics exposition
            mres = await client.get("/metrics")
            assert mres.status_code == 200
            assert "worker_active_runs" in mres.text
            assert "worker_max_concurrent_runs" in mres.text

            # Backend unhealthy -> /readyz 503, /healthz still 200
            runner.healthy = False
            res = await client.get("/readyz")
            assert res.status_code == 503
            assert res.json()["status"] == "dependencies_unhealthy"
            assert (await client.get("/healthz")).status_code == 200
            runner.healthy = True

            # Stale heartbeat past TTL -> /healthz 503 and /readyz 503
            service._last_heartbeat_monotonic = time.monotonic() - 10.0
            res = await client.get("/healthz")
            assert res.status_code == 503
            assert res.json()["status"] == "stale_heartbeat"
            res = await client.get("/readyz")
            assert res.status_code == 503

            # Fresh again, then draining -> /readyz 503
            service._last_heartbeat_monotonic = time.monotonic()
            service.request_shutdown()
            res = await client.get("/readyz")
            assert res.status_code == 503
            assert res.json()["status"] == "draining"
        finally:
            await service.stop()
            await adapter_registry.stop()


def test_cli_workers_ls_table_json_and_error(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("QUEUE__REDIS_URL", raising=False)
    monkeypatch.delenv("REDIS_URL", raising=False)
    assert cli.resolve_redis_url() == cli.DEFAULT_REDIS_URL
    monkeypatch.setenv("REDIS_URL", "redis://env-a:6379/1")
    assert cli.resolve_redis_url() == "redis://env-a:6379/1"
    monkeypatch.setenv("QUEUE__REDIS_URL", "redis://env-b:6379/2")
    assert cli.resolve_redis_url() == "redis://env-b:6379/2"
    assert cli.resolve_redis_url("redis://flag:6379/3") == "redis://flag:6379/3"

    now = datetime(2026, 12, 1, 12, 0, 10, tzinfo=UTC)
    records = [
        HeartbeatRecord(
            worker_id="worker-a",
            hostname="pod-a",
            topic="mesh.alerts.v1",
            group="mesh-workers",
            active_runs=2,
            max_concurrency=5,
            started_at=now - timedelta(minutes=5),
            last_seen=now - timedelta(seconds=2),
        ),
        HeartbeatRecord(
            worker_id="worker-b",
            hostname="pod-b",
            topic="mesh.alerts.v1",
            group="mesh-workers",
            active_runs=0,
            max_concurrency=5,
            started_at=now - timedelta(minutes=3),
            last_seen=now - timedelta(seconds=1),
        ),
    ]

    assert cli.format_workers_table([]) == "No active workers found."
    table = cli.format_workers_table(records, now=now)
    assert "WORKER_ID" in table
    assert "worker-a" in table
    assert "worker-b" in table
    assert "2.0" in table

    raw_json = cli.format_workers_json(records, now=now)
    parsed = json.loads(raw_json)
    assert [item["worker_id"] for item in parsed] == ["worker-a", "worker-b"]
    assert parsed[0]["age_s"] == 2.0

    async def _fake_list(_url: str) -> list[HeartbeatRecord]:
        return records

    monkeypatch.setattr(cli, "list_workers_from_redis", _fake_list)
    rc = cli.main(["workers", "ls", "--redis-url", "redis://fake:6379/0"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "worker-a" in out
    assert "worker-b" in out

    rc = cli.main(["workers", "ls", "--json"])
    assert rc == 0
    out = capsys.readouterr().out
    assert len(json.loads(out)) == 2

    async def _failing_list(_url: str) -> list[HeartbeatRecord]:
        raise ConnectionError("redis down")

    monkeypatch.setattr(cli, "list_workers_from_redis", _failing_list)
    rc = cli.main(["workers", "ls"])
    assert rc == 1
    assert "Error querying Redis" in capsys.readouterr().err
