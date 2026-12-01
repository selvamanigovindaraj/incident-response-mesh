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
from worker.dedup import InMemoryDedupLedger, dedup_key
from worker.dlq import DLQEntry, ReplayResult, dlq_stream_name
from worker.heartbeat import HeartbeatRecord, InMemoryHeartbeatStore, heartbeat_key
from worker.metrics import WorkerMetrics
from worker.probe import create_probe_app
from worker.retry import (
    InMemoryRetryScheduler,
    compute_backoff_seconds,
    retry_zset_key,
)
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
        ("retryable", 1, None, "retryable_error"),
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


def test_router_populates_replay_provenance_headers() -> None:
    router = EventRouter({"AlertReceived": "toy"})
    alert = _make_alert(incident_id="unassigned:fp-replay")

    no_replay = router.route(alert, headers={"x-other": "val"})
    assert no_replay is not None
    assert "replay_provenance" not in no_replay.input_state

    with_replay = router.route(
        alert,
        headers={
            "x-replay-of-dlq-id": "1700000000000-0",
            "x-replay-count": "2",
            "x-replay-lineage": "1699999999999-0,1700000000000-0",
            "x-replayed-at": "2026-12-01T12:00:00Z",
            "x-replayed-by": "oncall-alice",
            "x-unrelated": "ignore",
        },
    )
    assert with_replay is not None
    assert with_replay.input_state["replay_provenance"] == {
        "x-replay-of-dlq-id": "1700000000000-0",
        "x-replay-count": "2",
        "x-replay-lineage": "1699999999999-0,1700000000000-0",
        "x-replayed-at": "2026-12-01T12:00:00Z",
        "x-replayed-by": "oncall-alice",
    }


def test_worker_metrics_hardening_counters_and_gauges() -> None:
    metrics = WorkerMetrics(max_concurrency=3)
    metrics.record_dedup_hit()
    metrics.record_dedup_hit()
    metrics.record_retry("retryable")
    metrics.record_retry("unknown")
    metrics.record_dlq_routed("terminal_error")
    metrics.set_dlq_depth(4)
    metrics.set_retry_queue_depth(2)

    body, _ct = metrics.render()
    text = body.decode("utf-8")
    assert "worker_dedup_hits_total 2.0" in text
    assert 'worker_retries_total{tier="retryable"} 1.0' in text
    assert 'worker_retries_total{tier="unknown"} 1.0' in text
    assert 'worker_dlq_routed_total{reason="terminal_error"} 1.0' in text
    assert "worker_dlq_depth 4.0" in text
    assert "worker_retry_queue_depth 2.0" in text


@pytest.mark.asyncio
async def test_in_memory_dedup_ledger_ttl_and_delete() -> None:
    assert dedup_key("mesh-workers", "k1") == "mesh:workers:dedup:mesh-workers:k1"
    ledger = InMemoryDedupLedger()
    assert not await ledger.is_processed("mesh-workers", "k1")

    await ledger.mark_processed("mesh-workers", "k1", ttl_seconds=0.05)
    assert await ledger.is_processed("mesh-workers", "k1")

    await asyncio.sleep(0.07)
    assert not await ledger.is_processed("mesh-workers", "k1")

    await ledger.mark_processed("mesh-workers", "k2", ttl_seconds=5.0)
    await ledger.delete("mesh-workers", "k2")
    assert not await ledger.is_processed("mesh-workers", "k2")


@pytest.mark.asyncio
async def test_retry_backoff_and_in_memory_retry_scheduler() -> None:
    assert retry_zset_key("mesh.alerts.v1", "mesh-workers") == (
        "retry:mesh.alerts.v1:mesh-workers"
    )
    assert compute_backoff_seconds(2.0, 0) == 2.0
    assert compute_backoff_seconds(2.0, 1) == 4.0
    assert compute_backoff_seconds(2.0, 2) == 8.0

    with pytest.raises(ValueError, match="base_delay"):
        compute_backoff_seconds(0.0, 0)
    with pytest.raises(ValueError, match="attempt"):
        compute_backoff_seconds(1.0, -1)

    settings = _memory_settings()
    adapter_registry = AdapterRegistry(settings)
    await adapter_registry.start()
    try:
        queue = adapter_registry.get_queue()
        scheduler = InMemoryRetryScheduler(queue=queue)
        msg = wrap(_make_alert())
        msg.headers["_redis_msg_id"] = "1-0"
        msg.headers["_delivery_count"] = "2"
        msg.headers["x-retry-attempt"] = "1"
        msg.headers["x-retry-tier"] = "retryable"

        await scheduler.schedule("t", "g", msg, delay_seconds=0.05)
        assert await scheduler.depth("t", "g") == 1
        assert await scheduler.promote_due("t", "g") == 0

        scheduled = scheduler.scheduled_messages("t", "g")
        assert len(scheduled) == 1
        assert "_redis_msg_id" not in scheduled[0].headers
        assert "_delivery_count" not in scheduled[0].headers
        assert scheduled[0].headers["x-retry-attempt"] == "1"

        await asyncio.sleep(0.07)
        assert await scheduler.promote_due("t", "g") == 1
        assert await scheduler.depth("t", "g") == 0
    finally:
        await adapter_registry.stop()


@pytest.mark.asyncio
async def test_dedup_mark_before_ack_and_duplicate_skip() -> None:
    settings = _memory_settings(
        worker_id="w-dedup",
        heartbeat_interval_seconds=0.2,
        heartbeat_ttl_seconds=1.0,
    )
    adapter_registry = AdapterRegistry(settings)
    await adapter_registry.start()
    queue = adapter_registry.get_queue()

    call_order: list[str] = []
    inner_ledger = InMemoryDedupLedger()

    class _RecordingLedger:
        async def is_processed(self, group: str, idempotency_key: str) -> bool:
            return await inner_ledger.is_processed(group, idempotency_key)

        async def mark_processed(
            self, group: str, idempotency_key: str, *, ttl_seconds: float
        ) -> None:
            call_order.append("mark_processed")
            await inner_ledger.mark_processed(
                group, idempotency_key, ttl_seconds=ttl_seconds
            )

        async def delete(self, group: str, idempotency_key: str) -> None:
            await inner_ledger.delete(group, idempotency_key)

    orig_ack = queue.ack

    async def _recording_ack(msg: Message) -> None:
        call_order.append("ack")
        await orig_ack(msg)

    queue.ack = _recording_ack  # type: ignore[method-assign]

    runner = _FakeRunner()
    service = WorkerService(
        settings,
        adapter_registry=adapter_registry,
        runner=runner,
        heartbeat_store=InMemoryHeartbeatStore(),
        dedup_ledger=_RecordingLedger(),
        enable_probe_server=False,
    )
    msg = wrap(_make_alert(event_id="evt-dup-1"))

    await service.start()
    try:
        # First delivery executes graph, marks processed BEFORE ack
        await service._semaphore.acquire()
        await service._handle_message(msg)
        assert call_order == ["mark_processed", "ack"]
        assert len(runner.run_calls) == 1

        # Second & third deliveries skip runner, increment dedup_hits_total, ack immediately
        for _ in range(2):
            await service._semaphore.acquire()
            await service._handle_message(msg)

        assert len(runner.run_calls) == 1
        assert service.metrics.dedup_hits_total._value.get() == 2.0
        assert (
            service.metrics.messages_total.labels(outcome="dedup_skipped")._value.get()
            == 2.0
        )
    finally:
        await service.stop()
        await adapter_registry.stop()


@pytest.mark.asyncio
async def test_three_tier_error_policy_headers_and_exhaustion() -> None:
    settings = _memory_settings(
        worker_id="w-tiers",
        heartbeat_interval_seconds=0.2,
        heartbeat_ttl_seconds=1.0,
        retry_max_attempts=2,
        unknown_max_retries=1,
        retry_base_delay_seconds=0.05,
        retry_poll_interval_seconds=0.5,
    )
    adapter_registry = AdapterRegistry(settings)
    await adapter_registry.start()
    queue = adapter_registry.get_queue()
    nacked_messages: list[tuple[Message, bool]] = []

    async def _capture_nack(msg: Message, requeue: bool = True) -> None:
        nacked_messages.append((msg, requeue))

    queue.nack = _capture_nack  # type: ignore[method-assign]
    retry_scheduler = InMemoryRetryScheduler(queue=queue)

    # 1. TERMINAL -> immediate DLQ with full error context
    terminal_runner = _FakeRunner(
        result=RunResult(
            status=RunStatus.FAILED,
            thread_id="incident:unassigned-fp-abc123:toy",
            incident_id="unassigned-fp-abc123",
            graph_name="toy",
            total_duration_ms=1.0,
            error=RunError(
                kind=ErrorKind.TERMINAL,
                error_type="TerminalRuntimeError",
                message="schema mismatch",
                node_name="analyze",
            ),
        )
    )
    service = WorkerService(
        settings,
        adapter_registry=adapter_registry,
        runner=terminal_runner,
        heartbeat_store=InMemoryHeartbeatStore(),
        retry_scheduler=retry_scheduler,
        enable_probe_server=False,
    )
    await service.start()
    try:
        term_msg = wrap(_make_alert(event_id="evt-term"))
        term_msg.headers["_delivery_count"] = "1"
        await service._semaphore.acquire()
        await service._handle_message(term_msg)
        assert len(nacked_messages) == 1
        dlq_msg, requeue_flag = nacked_messages[-1]
        assert requeue_flag is False
        assert dlq_msg.headers["dlq_reason"] == "terminal_error"
        assert dlq_msg.headers["dlq_error_kind"] == "terminal"
        assert dlq_msg.headers["dlq_error_type"] == "TerminalRuntimeError"
        assert dlq_msg.headers["dlq_error_message"] == "schema mismatch"
        assert dlq_msg.headers["dlq_node_name"] == "analyze"
        assert dlq_msg.headers["dlq_worker_id"] == "w-tiers"
        assert dlq_msg.headers["dlq_delivery_count"] == "1"
        assert "dlq_failed_at" in dlq_msg.headers
        assert (
            service.metrics.dlq_routed_total.labels(
                reason="terminal_error"
            )._value.get()
            == 1.0
        )

        # 2. RETRYABLE -> attempt 0 schedules attempt=1; attempt 2 (exhausted) -> DLQ
        service._runner = _FakeRunner(
            result=RunResult(
                status=RunStatus.FAILED,
                thread_id="incident:unassigned-fp-abc123:toy",
                incident_id="unassigned-fp-abc123",
                graph_name="toy",
                total_duration_ms=1.0,
                error=RunError(
                    kind=ErrorKind.RETRYABLE,
                    error_type="TimeoutError",
                    message="upstream timeout",
                    node_name="gather",
                ),
            )
        )
        ret_msg = wrap(_make_alert(event_id="evt-retry"))
        await service._semaphore.acquire()
        await service._handle_message(ret_msg)
        assert (
            service.metrics.retries_total.labels(tier="retryable")._value.get() == 1.0
        )
        scheduled = retry_scheduler.scheduled_messages(
            settings.worker.topic, settings.worker.consumer_group
        )
        assert any(
            m.headers.get("x-retry-attempt") == "1"
            and m.headers.get("x-retry-tier") == "retryable"
            for m in scheduled
        )

        exhausted_ret = wrap(_make_alert(event_id="evt-retry-done"))
        exhausted_ret.headers["x-retry-attempt"] = "2"
        await service._semaphore.acquire()
        await service._handle_message(exhausted_ret)
        assert nacked_messages[-1][1] is False
        assert nacked_messages[-1][0].headers["dlq_reason"] == "retry_exhausted"

        # 3. UNKNOWN -> attempt 0 schedules 1 retry; attempt 1 -> DLQ
        service._runner = _FakeRunner(
            result=RunResult(
                status=RunStatus.FAILED,
                thread_id="incident:unassigned-fp-abc123:toy",
                incident_id="unassigned-fp-abc123",
                graph_name="toy",
                total_duration_ms=1.0,
                error=RunError(
                    kind=ErrorKind.UNKNOWN,
                    error_type="RuntimeError",
                    message="mystery boom",
                    node_name="summarize",
                ),
            )
        )
        unk_msg = wrap(_make_alert(event_id="evt-unk"))
        await service._semaphore.acquire()
        await service._handle_message(unk_msg)
        assert service.metrics.retries_total.labels(tier="unknown")._value.get() == 1.0

        unk_exhausted = wrap(_make_alert(event_id="evt-unk-2"))
        unk_exhausted.headers["x-retry-attempt"] = "1"
        await service._semaphore.acquire()
        await service._handle_message(unk_exhausted)
        assert nacked_messages[-1][1] is False
        assert nacked_messages[-1][0].headers["dlq_reason"] == "unknown_retry_exhausted"
    finally:
        await service.stop()
        await adapter_registry.stop()


def test_cli_dlq_ls_inspect_and_replay(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert dlq_stream_name("mesh.alerts.v1") == "mesh.alerts.v1.dlq"
    entry = DLQEntry(
        dlq_id="1700000000001-0",
        topic="mesh.alerts.v1",
        dlq_stream="mesh.alerts.v1.dlq",
        idempotency_key="idem-dlq-1",
        payload={"event_type": "AlertReceived", "incident_id": "inc-1"},
        headers={
            "dlq_reason": "terminal_error",
            "dlq_error_kind": "terminal",
            "dlq_error_type": "TerminalRuntimeError",
            "dlq_error_message": "bad payload",
            "dlq_delivery_count": "1",
            "dlq_failed_at": "2026-12-01T12:00:00Z",
            "x-replay-count": "1",
            "x-replay-lineage": "1700000000000-0",
        },
    )
    assert entry.event_type == "AlertReceived"
    assert entry.reason == "terminal_error"
    assert entry.replay_count == 1
    assert entry.replay_lineage == "1700000000000-0"

    assert cli.format_dlq_table([]) == "No DLQ entries found."
    table = cli.format_dlq_table([entry])
    assert "DLQ_ID" in table
    assert "1700000000001-0" in table
    assert "terminal_error" in table

    async def _fake_ls(_url: str, *, topic: str, limit: int) -> list[DLQEntry]:
        assert topic == "mesh.alerts.v1"
        assert limit == 25
        return [entry]

    monkeypatch.setattr(cli, "list_dlq_from_redis", _fake_ls)
    assert cli.main(["dlq", "ls", "--topic", "mesh.alerts.v1", "--limit", "25"]) == 0
    assert "1700000000001-0" in capsys.readouterr().out

    assert (
        cli.main(["dlq", "ls", "--topic", "mesh.alerts.v1", "--limit", "25", "--json"])
        == 0
    )
    ls_json = json.loads(capsys.readouterr().out)
    assert len(ls_json) == 1
    assert ls_json[0]["dlq_id"] == "1700000000001-0"

    async def _fake_inspect(_url: str, *, topic: str, dlq_id: str) -> DLQEntry | None:
        return entry if dlq_id == "1700000000001-0" else None

    monkeypatch.setattr(cli, "inspect_dlq_from_redis", _fake_inspect)
    assert cli.main(["dlq", "inspect", "1700000000001-0"]) == 0
    inspected = json.loads(capsys.readouterr().out)
    assert inspected["headers"]["dlq_error_type"] == "TerminalRuntimeError"

    assert cli.main(["dlq", "inspect", "missing-id"]) == 1
    assert "not found" in capsys.readouterr().err

    replay_res = ReplayResult(
        dlq_id="1700000000001-0",
        new_stream_id="1700000000009-0",
        source_topic="mesh.alerts.v1",
        group="mesh-workers",
        idempotency_key="idem-dlq-1",
        deleted_from_dlq=True,
        replay_headers={
            "x-replay-of-dlq-id": "1700000000001-0",
            "x-replayed-at": "2026-12-01T12:05:00Z",
            "x-replayed-by": "oncall-alice",
            "x-replay-count": "2",
            "x-replay-lineage": "1700000000000-0,1700000000001-0",
        },
    )

    async def _fake_replay(
        _url: str,
        *,
        topic: str,
        dlq_id: str,
        group: str,
        keep: bool,
        replayed_by: str | None,
    ) -> ReplayResult:
        if dlq_id == "missing":
            raise KeyError("DLQ entry 'missing' not found")
        assert topic == "mesh.alerts.v1"
        assert group == "mesh-workers"
        assert replayed_by == "oncall-alice"
        return replay_res.model_copy(update={"deleted_from_dlq": not keep})

    monkeypatch.setattr(cli, "replay_dlq_from_redis", _fake_replay)
    assert (
        cli.main(
            [
                "dlq",
                "replay",
                "1700000000001-0",
                "--replayed-by",
                "oncall-alice",
            ]
        )
        == 0
    )
    assert "removed from DLQ" in capsys.readouterr().out

    assert (
        cli.main(
            [
                "dlq",
                "replay",
                "1700000000001-0",
                "--keep",
                "--replayed-by",
                "oncall-alice",
                "--json",
            ]
        )
        == 0
    )
    rep_json = json.loads(capsys.readouterr().out)
    assert rep_json["deleted_from_dlq"] is False
    assert rep_json["replay_headers"]["x-replay-lineage"] == (
        "1700000000000-0,1700000000001-0"
    )

    assert cli.main(["dlq", "replay", "missing"]) == 1
    assert "not found" in capsys.readouterr().err


@pytest.mark.asyncio
async def test_in_memory_retry_scheduler_bypasses_default_dedup_window() -> None:
    """Promoted retries must not be dropped by InMemoryQueue's default 300s dedup window."""
    from ports_testing.fakes import InMemoryQueue

    queue = InMemoryQueue(dedup_window=300.0)
    scheduler = InMemoryRetryScheduler(queue=queue)
    topic = "mesh.alerts.v1"
    group = "mesh-workers"
    msg = wrap(_make_alert(event_id="evt-mem-retry"))

    consumer = queue.consume(topic, group)
    try:
        await queue.publish(topic, msg)
        first = await asyncio.wait_for(anext(consumer), timeout=1.0)
        await queue.ack(first)

        retry_msg = first.model_copy(
            update={"headers": {**first.headers, "x-retry-attempt": "1"}}
        )
        await scheduler.schedule(topic, group, retry_msg, delay_seconds=0.0)
        promoted = await scheduler.promote_due(topic, group)
        assert promoted == 1

        second = await asyncio.wait_for(anext(consumer), timeout=1.0)
        assert second.idempotency_key == msg.idempotency_key
        assert second.headers["x-retry-attempt"] == "1"
    finally:
        await consumer.aclose()  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_pre_run_exceptions_use_classify_error_and_poison_callback_wired(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pre-run exceptions classify via classify_error() and poison callback updates metrics."""
    from runtime.errors import GraphNotFoundError

    from worker.dedup import DedupLedger
    from worker.dlq import DLQDepthProvider, InMemoryDLQStore
    from worker.retry import RetryScheduler

    assert isinstance(InMemoryDedupLedger(), DedupLedger)
    assert isinstance(InMemoryRetryScheduler(), RetryScheduler)
    assert isinstance(InMemoryDLQStore(), DLQDepthProvider)

    monkeypatch.setenv("WORKER__DLQ_SUFFIX", ".dead")
    assert cli.resolve_dlq_suffix() == ".dead"
    assert cli.resolve_dlq_suffix(".custom") == ".custom"

    settings = _memory_settings(
        worker_id="w-pre-run",
        heartbeat_interval_seconds=0.2,
        heartbeat_ttl_seconds=1.0,
        retry_max_attempts=2,
        unknown_max_retries=1,
        retry_base_delay_seconds=0.05,
        retry_poll_interval_seconds=0.5,
    )
    adapter_registry = AdapterRegistry(settings)
    await adapter_registry.start()
    queue = adapter_registry.get_queue()

    poison_callbacks: list[Any] = []
    queue.set_on_poison_routed = poison_callbacks.append  # type: ignore[attr-defined]

    nacked_messages: list[tuple[Message, bool]] = []

    async def _capture_nack(msg: Message, requeue: bool = True) -> None:
        nacked_messages.append((msg, requeue))

    queue.nack = _capture_nack  # type: ignore[method-assign]
    retry_scheduler = InMemoryRetryScheduler(queue=queue)

    class _PreRunFailingRunner(_FakeRunner):
        def __init__(self, exc: Exception) -> None:
            super().__init__()
            self._exc = exc

        async def get_state(self, incident_id: str, graph_name: str) -> Any:
            raise self._exc

    service = WorkerService(
        settings,
        adapter_registry=adapter_registry,
        runner=_PreRunFailingRunner(GraphNotFoundError("unknown graph")),
        heartbeat_store=InMemoryHeartbeatStore(),
        retry_scheduler=retry_scheduler,
        enable_probe_server=False,
    )
    await service.start()
    try:
        # Poison callback registered during start() increments worker_dlq_routed_total
        assert len(poison_callbacks) == 1
        poison_callbacks[0]("poison_max_deliveries")
        assert (
            service.metrics.dlq_routed_total.labels(
                reason="poison_max_deliveries"
            )._value.get()
            == 1.0
        )

        # GraphNotFoundError (TERMINAL) -> immediate DLQ, zero retries
        term_msg = wrap(_make_alert(event_id="evt-prerun-term"))
        await service._semaphore.acquire()
        await service._handle_message(term_msg)
        assert len(nacked_messages) == 1
        dlq_msg, requeue_flag = nacked_messages[-1]
        assert requeue_flag is False
        assert dlq_msg.headers["dlq_reason"] == "terminal_error"
        assert dlq_msg.headers["dlq_error_kind"] == "terminal"
        assert dlq_msg.headers["dlq_error_type"] == "GraphNotFoundError"
        assert (
            await retry_scheduler.depth(
                settings.worker.topic, settings.worker.consumer_group
            )
            == 0
        )

        # TimeoutError (RETRYABLE) -> schedules retryable tier
        service._runner = _PreRunFailingRunner(TimeoutError("pg pool busy"))
        retry_msg = wrap(_make_alert(event_id="evt-prerun-retry"))
        await service._semaphore.acquire()
        await service._handle_message(retry_msg)
        assert (
            service.metrics.retries_total.labels(tier="retryable")._value.get() == 1.0
        )
        assert (
            await retry_scheduler.depth(
                settings.worker.topic, settings.worker.consumer_group
            )
            == 1
        )
    finally:
        await service.stop()
        await adapter_registry.stop()
