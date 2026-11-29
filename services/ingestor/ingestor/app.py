from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

from adapters.registry import AdapterRegistry
from config.settings import AppSettings, PostgresSettings
from events import AlertReceived, topic_for_event, wrap
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from ports.types import Message
from prometheus_client import CollectorRegistry
from pydantic import ValidationError

from ingestor.auth import verify_bearer_token
from ingestor.metrics import IngestorMetrics
from ingestor.normalizer import normalize_alert
from ingestor.schemas import AlertmanagerWebhookPayload

logger = logging.getLogger("ingestor")


def load_ingestor_settings() -> AppSettings:
    """Load AppSettings for the stateless ingestor (Postgres explicitly disabled)."""
    return AppSettings(
        service_name="ingestor",
        postgres=PostgresSettings(dsn=None),
    )


def _extract_trace_context(request: Request) -> dict[str, str]:
    trace_ctx: dict[str, str] = {}
    for header in ("traceparent", "tracestate"):
        val = request.headers.get(header)
        if val:
            trace_ctx[header] = val
    return trace_ctx


def _error_response(
    status_code: int,
    *,
    code: str,
    message: str,
    details: list[str] | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    error_body: dict[str, Any] = {"code": code, "message": message}
    if details is not None:
        error_body["details"] = details
    return JSONResponse(
        status_code=status_code,
        content={"error": error_body},
        headers=headers,
    )


def create_app(
    settings: AppSettings | None = None,
    *,
    registry: AdapterRegistry | None = None,
    metrics_registry: CollectorRegistry | None = None,
) -> FastAPI:
    """Create and configure the Alertmanager ingestor FastAPI application."""
    resolved_settings = settings if settings is not None else load_ingestor_settings()
    adapter_registry = (
        registry if registry is not None else AdapterRegistry(resolved_settings)
    )
    metrics = IngestorMetrics(registry=metrics_registry)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        token_ref = resolved_settings.ingestor.webhook_token
        if token_ref is None:
            raise RuntimeError(
                "ingestor.webhook_token must be configured before starting ingestor"
            )
        await adapter_registry.start()
        try:
            secret_store = adapter_registry.get_secret_store()
            token = (await token_ref.resolve(secret_store)).strip()
            if not token:
                raise RuntimeError("ingestor.webhook_token resolved to an empty value")
            app.state.webhook_token = token
            app.state.adapter_registry = adapter_registry
            app.state.metrics = metrics
            app.state.settings = resolved_settings
            yield
        finally:
            await adapter_registry.stop()

    app = FastAPI(
        title="Incident Response Mesh — Alertmanager Ingestor",
        version="0.1.0",
        lifespan=lifespan,
    )

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz() -> Response:
        healthy = await adapter_registry.check_redis_health()
        if not healthy:
            return JSONResponse(status_code=503, content={"status": "not_ready"})
        return JSONResponse(status_code=200, content={"status": "ready"})

    @app.get("/metrics")
    async def get_metrics() -> Response:
        body, content_type = metrics.render()
        return Response(content=body, media_type=content_type)

    @app.post("/webhook/alertmanager")
    async def alertmanager_webhook(request: Request) -> Response:
        expected_token: str = request.app.state.webhook_token
        if not verify_bearer_token(
            request.headers.get("authorization"), expected_token
        ):
            metrics.webhook_errors_total.labels(reason="unauthorized").inc()
            metrics.webhooks_total.labels(outcome="unauthorized").inc()
            return _error_response(
                401,
                code="unauthorized",
                message="Invalid or missing bearer token",
                headers={"WWW-Authenticate": "Bearer"},
            )

        raw_bytes = await request.body()
        try:
            raw_json = json.loads(raw_bytes)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            metrics.webhook_errors_total.labels(reason="malformed_json").inc()
            metrics.webhooks_total.labels(outcome="invalid_payload").inc()
            return _error_response(
                400,
                code="invalid_payload",
                message="Malformed Alertmanager webhook payload",
                details=[str(exc)],
            )

        try:
            payload = AlertmanagerWebhookPayload.model_validate(raw_json)
        except ValidationError as exc:
            metrics.webhook_errors_total.labels(reason="validation_error").inc()
            metrics.webhooks_total.labels(outcome="invalid_payload").inc()
            details = [
                f"{'.'.join(str(p) for p in err['loc']) or 'body'}: {err['msg']}"
                for err in exc.errors()
            ]
            return _error_response(
                400,
                code="invalid_payload",
                message="Malformed Alertmanager webhook payload",
                details=details,
            )

        now = datetime.now(UTC)
        trace_context = _extract_trace_context(request)
        queue = adapter_registry.get_queue()

        # Prepare all firing events before publishing so normalization errors fail atomically
        to_publish: list[tuple[str, Message, AlertReceived]] = []
        ignored_count = 0
        for alert in payload.alerts:
            if alert.status == "resolved":
                ignored_count += 1
                continue
            event, idempotency_key = normalize_alert(
                alert,
                common_labels=payload.commonLabels,
                common_annotations=payload.commonAnnotations,
                group_labels=payload.groupLabels,
                group_key=payload.groupKey,
                received_at=now,
                service_name=resolved_settings.service_name,
            )
            msg = wrap(
                event,
                trace_context=trace_context,
                idempotency_key=idempotency_key,
            )
            to_publish.append((topic_for_event(event), msg, event))

        try:
            for topic, msg, event in to_publish:
                await queue.publish(topic, msg)
                logger.info(
                    "published alert event_id=%s alertname=%s namespace=%s service=%s severity=%s idempotency_key=%s",
                    event.event_id,
                    event.alertname,
                    event.namespace,
                    event.service,
                    event.severity,
                    msg.idempotency_key,
                )
        except Exception as exc:
            logger.exception("failed publishing AlertReceived to queue")
            metrics.webhook_errors_total.labels(reason="publish_error").inc()
            metrics.webhooks_total.labels(outcome="publish_error").inc()
            return _error_response(
                503,
                code="publish_error",
                message="Failed to publish alert events to bus",
                details=[str(exc)],
            )

        if to_publish:
            metrics.alerts_processed_total.labels(outcome="published").inc(
                len(to_publish)
            )
        if ignored_count:
            metrics.alerts_processed_total.labels(outcome="ignored_resolved").inc(
                ignored_count
            )
        metrics.webhooks_total.labels(outcome="accepted").inc()
        return JSONResponse(
            status_code=200,
            content={
                "status": "ok",
                "accepted": len(to_publish),
                "ignored": ignored_count,
            },
        )

    return app
