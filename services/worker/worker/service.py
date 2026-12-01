from __future__ import annotations

import asyncio
import logging
import socket
import time
import uuid
from collections.abc import AsyncIterator, Mapping
from contextlib import suppress
from datetime import UTC, datetime
from typing import Any, Protocol

import uvicorn
from adapters.registry import AdapterRegistry
from config.settings import AppSettings, PostgresSettings
from events import unwrap
from ports.interfaces import Queue
from ports.types import Message
from runtime import ErrorKind, GraphRegistry, GraphRunner, RunResult, RunStatus
from runtime.errors import classify_error

from worker.dedup import DedupLedger, InMemoryDedupLedger, RedisDedupLedger
from worker.dlq import DLQDepthProvider, DLQStore, InMemoryDLQStore
from worker.heartbeat import (
    HeartbeatRecord,
    HeartbeatStore,
    InMemoryHeartbeatStore,
    RedisHeartbeatStore,
)
from worker.metrics import WorkerMetrics
from worker.probe import create_probe_app
from worker.retry import (
    InMemoryRetryScheduler,
    RedisRetryScheduler,
    RetryScheduler,
    compute_backoff_seconds,
)
from worker.router import EventRouter

logger = logging.getLogger("worker.service")


def _parse_retry_attempt(headers: Mapping[str, str]) -> int:
    raw = headers.get("x-retry-attempt", "0")
    try:
        return max(0, int(raw))
    except ValueError:
        return 0


class RunnerProtocol(Protocol):
    """Minimal GraphRunner interface required by WorkerService."""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def check_health(self) -> bool: ...

    async def get_state(self, incident_id: str, graph_name: str) -> Any: ...

    async def run(
        self,
        incident_id: str,
        graph_name: str,
        input_state: Mapping[str, Any],
        *,
        recursion_limit: int | None = None,
    ) -> RunResult: ...

    async def resume(
        self,
        incident_id: str,
        graph_name: str,
        *,
        resume_value: Any = None,
        recursion_limit: int | None = None,
    ) -> RunResult: ...


class _NoSignalUvicornServer(uvicorn.Server):
    """Uvicorn server that leaves OS signal handling to WorkerService."""

    def install_signal_handlers(self) -> None:
        return


class WorkerService:
    """Horizontally scalable LangGraph worker with dedup, retry tiers, DLQ, and heartbeats."""

    def __init__(
        self,
        settings: AppSettings,
        *,
        graph_registry: GraphRegistry | None = None,
        adapter_registry: AdapterRegistry | None = None,
        runner: RunnerProtocol | None = None,
        heartbeat_store: HeartbeatStore | None = None,
        dedup_ledger: DedupLedger | None = None,
        retry_scheduler: RetryScheduler | None = None,
        dlq_store: DLQDepthProvider | None = None,
        metrics: WorkerMetrics | None = None,
        enable_probe_server: bool = True,
    ) -> None:
        self._settings = settings
        self._graph_registry = graph_registry
        self._hostname = socket.gethostname()
        self._worker_id = (
            settings.worker.worker_id
            if settings.worker.worker_id
            else f"{self._hostname}-{uuid.uuid4().hex[:8]}"
        )
        self._owns_adapter_registry = adapter_registry is None
        if adapter_registry is not None:
            self._adapter_registry = adapter_registry
        else:
            # Redis-only AdapterRegistry so Postgres has a single pool owned by GraphRunner
            redis_only_settings = settings.model_copy(
                update={"postgres": PostgresSettings(dsn=None)}
            )
            self._adapter_registry = AdapterRegistry(redis_only_settings)

        self._owns_runner = runner is None
        self._runner: RunnerProtocol | None = runner
        self._heartbeat_store: HeartbeatStore | None = heartbeat_store
        self._dedup_ledger: DedupLedger | None = dedup_ledger
        self._retry_scheduler: RetryScheduler | None = retry_scheduler
        self._dlq_store: DLQDepthProvider | None = dlq_store
        self._metrics = (
            metrics
            if metrics is not None
            else WorkerMetrics(max_concurrency=settings.worker.max_concurrency)
        )
        self._router = EventRouter(settings.worker.event_routes)
        self._enable_probe_server = enable_probe_server

        self._queue: Queue | None = None
        self._semaphore = asyncio.Semaphore(settings.worker.max_concurrency)
        self._stop_event = asyncio.Event()
        self._in_flight: set[asyncio.Task[None]] = set()
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._retry_promoter_task: asyncio.Task[None] | None = None
        self._probe_server: _NoSignalUvicornServer | None = None
        self._probe_task: asyncio.Task[None] | None = None

        self._started = False
        self._stopped = False
        self._started_at: datetime = datetime.now(UTC)
        self._last_heartbeat_monotonic: float | None = None

    @property
    def worker_id(self) -> str:
        return self._worker_id

    @property
    def metrics(self) -> WorkerMetrics:
        return self._metrics

    @property
    def active_runs(self) -> int:
        return self._metrics.current_active_runs

    @property
    def is_draining(self) -> bool:
        return self._stop_event.is_set()

    def last_heartbeat_age_seconds(self) -> float | None:
        if self._last_heartbeat_monotonic is None:
            return None
        return max(0.0, time.monotonic() - self._last_heartbeat_monotonic)

    def is_heartbeat_fresh(self) -> bool:
        age = self.last_heartbeat_age_seconds()
        if age is None:
            return False
        return age <= self._settings.worker.heartbeat_ttl_seconds

    async def check_dependencies(self) -> bool:
        redis_ok = await self._adapter_registry.check_redis_health()
        if not redis_ok:
            return False
        if self._runner is None:
            return False
        return await self._runner.check_health()

    def request_shutdown(self) -> None:
        """Signal the worker to stop fetching and begin graceful drain."""
        if not self._stop_event.is_set():
            logger.info("worker=%s shutdown requested", self._worker_id)
            self._stop_event.set()

    async def start(self) -> None:
        """Initialize connections, publish initial heartbeat, and start background tasks."""
        if self._started:
            return

        self._started_at = datetime.now(UTC)
        self._stopped = False

        if self._owns_adapter_registry:
            await self._adapter_registry.start()

        try:
            if self._owns_runner:
                self._runner = await GraphRunner.from_settings(
                    self._settings,
                    self._graph_registry,
                )
                await self._runner.start()

            self._queue = self._adapter_registry.get_queue()
            set_on_poison = getattr(self._queue, "set_on_poison_routed", None)
            if callable(set_on_poison):
                set_on_poison(self._metrics.record_dlq_routed)
            is_redis = self._settings.queue.backend == "redis"

            if self._heartbeat_store is None:
                if is_redis:
                    self._heartbeat_store = RedisHeartbeatStore(
                        self._adapter_registry.get_redis_client()
                    )
                else:
                    self._heartbeat_store = InMemoryHeartbeatStore()

            if self._dedup_ledger is None:
                if is_redis:
                    self._dedup_ledger = RedisDedupLedger(
                        self._adapter_registry.get_redis_client()
                    )
                else:
                    self._dedup_ledger = InMemoryDedupLedger()

            if self._retry_scheduler is None:
                if is_redis:
                    self._retry_scheduler = RedisRetryScheduler(
                        self._adapter_registry.get_redis_client()
                    )
                else:
                    self._retry_scheduler = InMemoryRetryScheduler(queue=self._queue)

            if self._dlq_store is None:
                if is_redis:
                    self._dlq_store = DLQStore(
                        self._adapter_registry.get_redis_client(),
                        dlq_suffix=self._settings.worker.dlq_suffix,
                    )
                else:
                    self._dlq_store = InMemoryDLQStore(queue=self._queue)

            # Write initial heartbeat and queue depths before entering the consume loop
            await self._publish_heartbeat()
            self._heartbeat_task = asyncio.create_task(
                self._heartbeat_loop(),
                name=f"worker-heartbeat-{self._worker_id}",
            )
            self._retry_promoter_task = asyncio.create_task(
                self._retry_promoter_loop(),
                name=f"worker-retry-promoter-{self._worker_id}",
            )

            if self._enable_probe_server:
                await self._start_probe_server()

            self._started = True
            logger.info(
                "worker=%s started topic=%s group=%s max_concurrency=%d",
                self._worker_id,
                self._settings.worker.topic,
                self._settings.worker.consumer_group,
                self._settings.worker.max_concurrency,
            )
        except Exception:
            await self.stop()
            raise

    async def stop(self) -> None:
        """Drain in-flight tasks, clean up heartbeat, and release resources."""
        if self._stopped:
            return
        self._stopped = True
        self._stop_event.set()

        # 1. Wait for in-flight runs up to shutdown_grace_seconds, then cancel & nack
        in_flight = list(self._in_flight)
        if in_flight:
            logger.info(
                "worker=%s draining %d in-flight runs (grace=%.2fs)",
                self._worker_id,
                len(in_flight),
                self._settings.worker.shutdown_grace_seconds,
            )
            _done, pending = await asyncio.wait(
                in_flight,
                timeout=self._settings.worker.shutdown_grace_seconds,
            )
            if pending:
                logger.warning(
                    "worker=%s drain grace expired; cancelling %d remaining runs",
                    self._worker_id,
                    len(pending),
                )
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)

        # 2. Stop retry promoter & heartbeat loops and delete own heartbeat key cleanly
        if self._retry_promoter_task is not None:
            self._retry_promoter_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._retry_promoter_task
            self._retry_promoter_task = None

        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._heartbeat_task
            self._heartbeat_task = None

        if self._heartbeat_store is not None:
            with suppress(Exception):
                await self._heartbeat_store.delete(self._worker_id)

        # 3. Stop probe HTTP server
        await self._stop_probe_server()

        # 4. Close GraphRunner and AdapterRegistry pools
        if self._owns_runner and self._runner is not None:
            with suppress(Exception):
                await self._runner.stop()
            self._runner = None

        if self._owns_adapter_registry:
            with suppress(Exception):
                await self._adapter_registry.stop()

        self._started = False
        logger.info("worker=%s stopped", self._worker_id)

    async def run_forever(self) -> None:
        """Start the worker, consume until shutdown is requested, and drain cleanly."""
        await self.start()
        try:
            await self._consume_loop()
        finally:
            await self.stop()

    async def _start_probe_server(self) -> None:
        app = create_probe_app(self)
        config = uvicorn.Config(
            app=app,
            host=self._settings.worker.probe_host,
            port=self._settings.worker.probe_port,
            log_level="warning",
            access_log=False,
        )
        server = _NoSignalUvicornServer(config)
        self._probe_server = server
        self._probe_task = asyncio.create_task(
            server.serve(),
            name=f"worker-probe-{self._worker_id}",
        )
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            if self._probe_task.done():
                exc = self._probe_task.exception()
                if exc is not None:
                    raise exc
                raise RuntimeError("Worker probe server exited before becoming ready")
            await asyncio.sleep(0.02)

    async def _stop_probe_server(self) -> None:
        if self._probe_server is not None:
            self._probe_server.should_exit = True
        if self._probe_task is not None:
            try:
                await asyncio.wait_for(self._probe_task, timeout=5.0)
            except TimeoutError:
                self._probe_task.cancel()
                with suppress(asyncio.CancelledError):
                    await self._probe_task
            except Exception:
                logger.exception(
                    "worker=%s error stopping probe server", self._worker_id
                )
            finally:
                self._probe_task = None
                self._probe_server = None

    async def _refresh_queue_depths(self) -> None:
        topic = self._settings.worker.topic
        group = self._settings.worker.consumer_group
        if self._dlq_store is not None:
            with suppress(Exception):
                dlq_len = await self._dlq_store.depth(topic)
                self._metrics.set_dlq_depth(dlq_len)
        if self._retry_scheduler is not None:
            with suppress(Exception):
                retry_len = await self._retry_scheduler.depth(topic, group)
                self._metrics.set_retry_queue_depth(retry_len)

    async def _publish_heartbeat(self) -> None:
        await self._refresh_queue_depths()
        if self._heartbeat_store is None:
            return
        record = HeartbeatRecord(
            worker_id=self._worker_id,
            hostname=self._hostname,
            topic=self._settings.worker.topic,
            group=self._settings.worker.consumer_group,
            active_runs=self.active_runs,
            max_concurrency=self._settings.worker.max_concurrency,
            started_at=self._started_at,
            last_seen=datetime.now(UTC),
        )
        try:
            await self._heartbeat_store.publish(
                record,
                self._settings.worker.heartbeat_ttl_seconds,
            )
            self._last_heartbeat_monotonic = time.monotonic()
            self._metrics.record_heartbeat("ok")
        except Exception:
            self._metrics.record_heartbeat("error")
            logger.warning(
                "worker=%s failed to publish heartbeat",
                self._worker_id,
                exc_info=True,
            )

    async def _heartbeat_loop(self) -> None:
        interval = self._settings.worker.heartbeat_interval_seconds
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
                break
            except TimeoutError:
                await self._publish_heartbeat()

    async def _retry_promoter_loop(self) -> None:
        interval = self._settings.worker.retry_poll_interval_seconds
        topic = self._settings.worker.topic
        group = self._settings.worker.consumer_group
        while not self._stop_event.is_set():
            try:
                if self._retry_scheduler is not None:
                    promoted = await self._retry_scheduler.promote_due(topic, group)
                    if promoted > 0:
                        logger.info(
                            "worker=%s promoted %d due retries to topic=%s",
                            self._worker_id,
                            promoted,
                            topic,
                        )
                        await self._refresh_queue_depths()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning(
                    "worker=%s error promoting due retries",
                    self._worker_id,
                    exc_info=True,
                )
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
                break
            except TimeoutError:
                continue

    async def _consume_loop(self) -> None:
        if self._queue is None:
            raise RuntimeError("WorkerService queue not initialized")

        stream_iter = self._queue.consume(
            self._settings.worker.topic,
            self._settings.worker.consumer_group,
        )
        try:
            while not self._stop_event.is_set():
                acquired = await self._acquire_permit_or_stop()
                if not acquired:
                    break
                msg = await self._next_message_or_stop(stream_iter)
                if msg is None:
                    self._semaphore.release()
                    break
                task = asyncio.create_task(
                    self._handle_message(msg),
                    name=f"worker-run-{msg.idempotency_key}",
                )
                self._in_flight.add(task)
                task.add_done_callback(self._in_flight.discard)
        finally:
            aclose = getattr(stream_iter, "aclose", None)
            if aclose is not None:
                with suppress(Exception):
                    await aclose()

    async def _acquire_permit_or_stop(self) -> bool:
        if self._stop_event.is_set():
            return False

        acquire_task = asyncio.create_task(self._semaphore.acquire())
        stop_task = asyncio.create_task(self._stop_event.wait())
        try:
            done, _pending = await asyncio.wait(
                {acquire_task, stop_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_task in done:
                if not acquire_task.done():
                    acquire_task.cancel()
                await asyncio.gather(acquire_task, return_exceptions=True)
                if (
                    not acquire_task.cancelled()
                    and acquire_task.exception() is None
                    and acquire_task.result() is True
                ):
                    self._semaphore.release()
                return False

            stop_task.cancel()
            await asyncio.gather(stop_task, return_exceptions=True)
            return True
        except BaseException:
            for t in (acquire_task, stop_task):
                if not t.done():
                    t.cancel()
            await asyncio.gather(acquire_task, stop_task, return_exceptions=True)
            raise

    async def _next_message_or_stop(
        self, stream_iter: AsyncIterator[Message]
    ) -> Message | None:
        if self._stop_event.is_set():
            return None

        async def _fetch_next() -> Message:
            return await anext(stream_iter)

        next_task: asyncio.Task[Message] = asyncio.create_task(_fetch_next())
        stop_task = asyncio.create_task(self._stop_event.wait())
        try:
            done, _pending = await asyncio.wait(
                {next_task, stop_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_task in done:
                if not next_task.done():
                    next_task.cancel()
                await asyncio.gather(next_task, return_exceptions=True)
                if not next_task.cancelled() and next_task.exception() is None:
                    # A message arrived right as shutdown triggered; requeue cleanly.
                    await self._safe_shielded_nack(next_task.result(), requeue=True)
                return None

            stop_task.cancel()
            await asyncio.gather(stop_task, return_exceptions=True)
            try:
                return next_task.result()
            except StopAsyncIteration:
                return None
        except BaseException:
            for t in (next_task, stop_task):
                if not t.done():
                    t.cancel()
            await asyncio.gather(next_task, stop_task, return_exceptions=True)
            raise

    async def _safe_shielded_nack(self, msg: Message, *, requeue: bool) -> None:
        if self._queue is None:
            return
        try:
            await asyncio.wait_for(
                asyncio.shield(self._queue.nack(msg, requeue=requeue)),
                timeout=5.0,
            )
        except Exception:
            logger.exception(
                "worker=%s failed shielded nack idempotency_key=%s",
                self._worker_id,
                msg.idempotency_key,
            )

    def _require_runner(self) -> RunnerProtocol:
        if self._runner is None:
            raise RuntimeError("WorkerService GraphRunner is not initialized")
        return self._runner

    async def _route_to_dlq(
        self,
        msg: Message,
        *,
        reason: str,
        error_kind: str,
        error_type: str,
        error_message: str,
        node_name: str | None,
    ) -> None:
        if self._queue is None:
            return
        dlq_headers = dict(msg.headers)
        dlq_headers.update(
            {
                "dlq_reason": reason,
                "dlq_error_kind": error_kind,
                "dlq_error_type": error_type,
                "dlq_error_message": error_message,
                "dlq_node_name": node_name or "",
                "dlq_worker_id": self._worker_id,
                "dlq_delivery_count": msg.headers.get("_delivery_count", "1"),
                "dlq_failed_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "dlq_source_topic": self._settings.worker.topic,
                "dlq_source_group": self._settings.worker.consumer_group,
            }
        )
        dlq_msg = msg.model_copy(update={"headers": dlq_headers})
        await self._queue.nack(dlq_msg, requeue=False)
        self._metrics.record_dlq_routed(reason)
        await self._refresh_queue_depths()

    async def _schedule_retry(
        self,
        msg: Message,
        *,
        attempt: int,
        tier: str,
    ) -> None:
        if self._queue is None:
            return
        if self._retry_scheduler is None:
            await self._queue.nack(msg, requeue=True)
            return

        delay = compute_backoff_seconds(
            self._settings.worker.retry_base_delay_seconds,
            attempt,
        )
        retry_headers = dict(msg.headers)
        retry_headers["x-retry-attempt"] = str(attempt + 1)
        retry_headers["x-retry-tier"] = tier
        retry_msg = msg.model_copy(update={"headers": retry_headers})

        await self._retry_scheduler.schedule(
            self._settings.worker.topic,
            self._settings.worker.consumer_group,
            retry_msg,
            delay_seconds=delay,
        )
        await self._queue.ack(msg)
        self._metrics.record_retry(tier)
        await self._refresh_queue_depths()

    async def _handle_failure(
        self,
        msg: Message,
        *,
        err_kind: ErrorKind,
        err_type: str,
        err_message: str,
        node_name: str | None,
        incident_id: str,
        graph_name: str,
    ) -> None:
        if err_kind == ErrorKind.TERMINAL:
            logger.error(
                "worker=%s terminal failure incident_id=%s graph=%s error=%s: %s",
                self._worker_id,
                incident_id,
                graph_name,
                err_type,
                err_message,
            )
            await self._route_to_dlq(
                msg,
                reason="terminal_error",
                error_kind=ErrorKind.TERMINAL.value,
                error_type=err_type,
                error_message=err_message,
                node_name=node_name,
            )
            self._metrics.record_message("terminal_error")
            return

        attempt = _parse_retry_attempt(msg.headers)

        if err_kind == ErrorKind.RETRYABLE:
            if attempt < self._settings.worker.retry_max_attempts:
                logger.warning(
                    "worker=%s retryable failure incident_id=%s graph=%s attempt=%d/%d error=%s: %s",
                    self._worker_id,
                    incident_id,
                    graph_name,
                    attempt + 1,
                    self._settings.worker.retry_max_attempts,
                    err_type,
                    err_message,
                )
                await self._schedule_retry(msg, attempt=attempt, tier="retryable")
                self._metrics.record_message("retryable_error")
            else:
                logger.error(
                    "worker=%s retryable retries exhausted incident_id=%s graph=%s error=%s: %s",
                    self._worker_id,
                    incident_id,
                    graph_name,
                    err_type,
                    err_message,
                )
                await self._route_to_dlq(
                    msg,
                    reason="retry_exhausted",
                    error_kind=ErrorKind.RETRYABLE.value,
                    error_type=err_type,
                    error_message=err_message,
                    node_name=node_name,
                )
                self._metrics.record_message("retry_exhausted")
            return

        # ErrorKind.UNKNOWN
        if attempt < self._settings.worker.unknown_max_retries:
            logger.warning(
                "worker=%s unknown failure incident_id=%s graph=%s attempt=%d/%d error=%s: %s",
                self._worker_id,
                incident_id,
                graph_name,
                attempt + 1,
                self._settings.worker.unknown_max_retries,
                err_type,
                err_message,
            )
            await self._schedule_retry(msg, attempt=attempt, tier="unknown")
            self._metrics.record_message("unknown_error")
        else:
            logger.error(
                "worker=%s unknown retries exhausted incident_id=%s graph=%s error=%s: %s",
                self._worker_id,
                incident_id,
                graph_name,
                err_type,
                err_message,
            )
            await self._route_to_dlq(
                msg,
                reason="unknown_retry_exhausted",
                error_kind=ErrorKind.UNKNOWN.value,
                error_type=err_type,
                error_message=err_message,
                node_name=node_name,
            )
            self._metrics.record_message("unknown_retry_exhausted")

    async def _handle_message(self, msg: Message) -> None:
        if self._queue is None:
            self._semaphore.release()
            raise RuntimeError("WorkerService queue is not initialized")

        self._metrics.on_run_start()
        group = self._settings.worker.consumer_group
        incident_id = "unknown"
        graph_name = "unknown"
        try:
            # 1. Consumer-side dedup ledger check before unwrap / graph execution
            if self._dedup_ledger is not None and await self._dedup_ledger.is_processed(
                group, msg.idempotency_key
            ):
                logger.info(
                    "worker=%s duplicate delivery skipped idempotency_key=%s",
                    self._worker_id,
                    msg.idempotency_key,
                )
                self._metrics.record_dedup_hit()
                self._metrics.record_message("dedup_skipped")
                await self._queue.ack(msg)
                return

            # 2. Unwrap message envelope (poison envelope -> immediate DLQ)
            try:
                event = unwrap(msg)
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "worker=%s poison message idempotency_key=%s; routing to DLQ: %s",
                    self._worker_id,
                    msg.idempotency_key,
                    exc,
                )
                await self._route_to_dlq(
                    msg,
                    reason="invalid_message",
                    error_kind=ErrorKind.TERMINAL.value,
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                    node_name=None,
                )
                self._metrics.record_message("invalid_message")
                return

            # 3. Route event (forwarding any x-replay-* provenance headers)
            routed = self._router.route(event, headers=msg.headers)
            if routed is None:
                logger.info(
                    "worker=%s unrouted event_type=%s incident_id=%s; acking",
                    self._worker_id,
                    event.event_type,
                    event.incident_id,
                )
                await self._queue.ack(msg)
                self._metrics.record_message("unrouted")
                return

            incident_id = routed.incident_id
            graph_name = routed.graph_name

            # 4. Run or resume graph via GraphRunner
            runner = self._require_runner()
            state = await runner.get_state(routed.incident_id, routed.graph_name)
            has_pending_next = state is not None and bool(getattr(state, "next", ()))

            if has_pending_next:
                logger.info(
                    "worker=%s resuming incident_id=%s graph=%s next=%s",
                    self._worker_id,
                    routed.incident_id,
                    routed.graph_name,
                    getattr(state, "next", ()),
                )
                result = await runner.resume(routed.incident_id, routed.graph_name)
            else:
                result = await runner.run(
                    routed.incident_id,
                    routed.graph_name,
                    routed.input_state,
                )

            # 5. Record dedup ledger BEFORE ack on completion/interrupt; route failures by tier
            effective_ttl = self._settings.worker.effective_dedup_ledger_ttl_seconds(
                self._settings.queue
            )
            if result.status == RunStatus.COMPLETED:
                if self._dedup_ledger is not None:
                    await self._dedup_ledger.mark_processed(
                        group,
                        msg.idempotency_key,
                        ttl_seconds=effective_ttl,
                    )
                await self._queue.ack(msg)
                outcome = "resumed_completed" if has_pending_next else "completed"
                self._metrics.record_message(outcome)
            elif result.status == RunStatus.INTERRUPTED:
                if self._dedup_ledger is not None:
                    await self._dedup_ledger.mark_processed(
                        group,
                        msg.idempotency_key,
                        ttl_seconds=effective_ttl,
                    )
                await self._queue.ack(msg)
                self._metrics.record_message("interrupted")
            else:
                err = result.error
                await self._handle_failure(
                    msg,
                    err_kind=err.kind if err is not None else ErrorKind.UNKNOWN,
                    err_type=err.error_type if err is not None else "UnknownRunError",
                    err_message=(
                        err.message if err is not None else "Graph execution failed"
                    ),
                    node_name=err.node_name if err is not None else None,
                    incident_id=routed.incident_id,
                    graph_name=routed.graph_name,
                )
        except asyncio.CancelledError:
            logger.warning(
                "worker=%s run cancelled during shutdown; nacking requeue=True idempotency_key=%s",
                self._worker_id,
                msg.idempotency_key,
            )
            await self._safe_shielded_nack(msg, requeue=True)
            self._metrics.record_message("shutdown_nacked")
            raise
        except Exception as exc:
            logger.exception(
                "worker=%s unexpected error handling message idempotency_key=%s",
                self._worker_id,
                msg.idempotency_key,
            )
            try:
                await self._handle_failure(
                    msg,
                    err_kind=classify_error(exc),
                    err_type=type(exc).__name__,
                    err_message=str(exc),
                    node_name=None,
                    incident_id=incident_id,
                    graph_name=graph_name,
                )
            except Exception:  # noqa: BLE001
                await self._safe_shielded_nack(msg, requeue=True)
                self._metrics.record_message("unexpected_error")
        finally:
            # Decrement active_runs BEFORE releasing the semaphore permit so the
            # observed gauge can never momentarily exceed max_concurrency.
            self._metrics.on_run_end()
            self._semaphore.release()
