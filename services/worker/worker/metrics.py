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

    def render(self) -> tuple[bytes, str]:
        return generate_latest(self.registry), CONTENT_TYPE_LATEST
