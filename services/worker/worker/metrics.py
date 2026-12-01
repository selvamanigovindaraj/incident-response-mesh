from __future__ import annotations

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    generate_latest,
)


class WorkerMetrics:
    """Prometheus metrics and concurrency tracking for WorkerService."""

    def __init__(
        self,
        registry: CollectorRegistry | None = None,
        *,
        max_concurrency: int = 5,
    ) -> None:
        self.registry: CollectorRegistry = (
            CollectorRegistry() if registry is None else registry
        )
        self.active_runs = Gauge(
            "worker_active_runs",
            "Current number of in-flight graph runs on this worker",
            registry=self.registry,
        )
        self.max_concurrent_runs = Gauge(
            "worker_max_concurrent_runs",
            "Configured maximum concurrent graph runs for this worker",
            registry=self.registry,
        )
        self.max_concurrent_runs.set(max_concurrency)
        self.messages_total = Counter(
            "worker_messages_total",
            "Total queue messages processed by outcome",
            labelnames=("outcome",),
            registry=self.registry,
        )
        self.heartbeats_total = Counter(
            "worker_heartbeats_total",
            "Total worker heartbeat writes by outcome",
            labelnames=("outcome",),
            registry=self.registry,
        )
        self.dedup_hits_total = Counter(
            "worker_dedup_hits_total",
            "Total duplicate messages skipped via consumer dedup ledger",
            registry=self.registry,
        )
        self.retries_total = Counter(
            "worker_retries_total",
            "Total messages scheduled for delayed retry by error tier",
            labelnames=("tier",),
            registry=self.registry,
        )
        self.dlq_routed_total = Counter(
            "worker_dlq_routed_total",
            "Total messages routed to the dead-letter queue by reason",
            labelnames=("reason",),
            registry=self.registry,
        )
        self.dlq_depth = Gauge(
            "worker_dlq_depth",
            "Current number of entries in the dead-letter stream",
            registry=self.registry,
        )
        self.dlq_depth.set(0)
        self.retry_queue_depth = Gauge(
            "worker_retry_queue_depth",
            "Current number of entries waiting in the retry sorted set",
            registry=self.registry,
        )
        self.retry_queue_depth.set(0)
        self._active_count: int = 0
        self._peak_active_runs: int = 0

    @property
    def current_active_runs(self) -> int:
        return self._active_count

    @property
    def peak_active_runs(self) -> int:
        return self._peak_active_runs

    def on_run_start(self) -> int:
        self._active_count += 1
        self._peak_active_runs = max(self._peak_active_runs, self._active_count)
        self.active_runs.set(self._active_count)
        return self._active_count

    def on_run_end(self) -> int:
        self._active_count = max(0, self._active_count - 1)
        self.active_runs.set(self._active_count)
        return self._active_count

    def record_message(self, outcome: str) -> None:
        self.messages_total.labels(outcome=outcome).inc()

    def record_heartbeat(self, outcome: str) -> None:
        self.heartbeats_total.labels(outcome=outcome).inc()

    def record_dedup_hit(self) -> None:
        self.dedup_hits_total.inc()

    def record_retry(self, tier: str) -> None:
        self.retries_total.labels(tier=tier).inc()

    def record_dlq_routed(self, reason: str) -> None:
        self.dlq_routed_total.labels(reason=reason).inc()

    def set_dlq_depth(self, depth: int) -> None:
        self.dlq_depth.set(max(0, depth))

    def set_retry_queue_depth(self, depth: int) -> None:
        self.retry_queue_depth.set(max(0, depth))

    def render(self) -> tuple[bytes, str]:
        return generate_latest(self.registry), CONTENT_TYPE_LATEST
