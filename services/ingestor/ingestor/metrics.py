from __future__ import annotations

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    CollectorRegistry,
    Counter,
    generate_latest,
)


class IngestorMetrics:
    """Prometheus metrics for the Alertmanager webhook ingestor."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry: CollectorRegistry = REGISTRY if registry is None else registry
        self.webhooks_total = Counter(
            "ingestor_webhooks_total",
            "Total Alertmanager webhook requests by outcome",
            labelnames=("outcome",),
            registry=self.registry,
        )
        self.alerts_processed_total = Counter(
            "ingestor_alerts_processed_total",
            "Total alerts processed from valid webhook payloads by outcome",
            labelnames=("outcome",),
            registry=self.registry,
        )
        self.webhook_errors_total = Counter(
            "ingestor_webhook_errors_total",
            "Total webhook error responses by reason",
            labelnames=("reason",),
            registry=self.registry,
        )

    def render(self) -> tuple[bytes, str]:
        return generate_latest(self.registry), CONTENT_TYPE_LATEST
