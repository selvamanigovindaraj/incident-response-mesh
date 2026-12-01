from __future__ import annotations

from typing import Protocol

from fastapi import FastAPI, Response
from fastapi.responses import JSONResponse

from worker.metrics import WorkerMetrics


class ProbeTarget(Protocol):
    """Minimal worker state surface exposed to HTTP probe endpoints."""

    @property
    def worker_id(self) -> str: ...

    @property
    def is_draining(self) -> bool: ...

    @property
    def active_runs(self) -> int: ...

    @property
    def metrics(self) -> WorkerMetrics: ...

    def last_heartbeat_age_seconds(self) -> float | None: ...

    def is_heartbeat_fresh(self) -> bool: ...

    async def check_dependencies(self) -> bool: ...


def create_probe_app(worker: ProbeTarget) -> FastAPI:
    """Create the lightweight HTTP app serving /healthz, /readyz, and /metrics."""
    app = FastAPI(
        title="Incident Response Mesh — Worker Probes",
        version="0.1.0",
    )

    @app.get("/healthz")
    async def healthz() -> Response:
        age = worker.last_heartbeat_age_seconds()
        rounded_age = round(age, 3) if age is not None else None
        if worker.is_heartbeat_fresh():
            return JSONResponse(
                status_code=200,
                content={
                    "status": "ok",
                    "worker_id": worker.worker_id,
                    "active_runs": worker.active_runs,
                    "last_heartbeat_age_s": rounded_age,
                },
            )
        return JSONResponse(
            status_code=503,
            content={
                "status": "stale_heartbeat",
                "worker_id": worker.worker_id,
                "last_heartbeat_age_s": rounded_age,
            },
        )

    @app.get("/readyz")
    async def readyz() -> Response:
        if worker.is_draining:
            return JSONResponse(
                status_code=503,
                content={"status": "draining", "worker_id": worker.worker_id},
            )
        if not worker.is_heartbeat_fresh():
            return JSONResponse(
                status_code=503,
                content={"status": "stale_heartbeat", "worker_id": worker.worker_id},
            )
        deps_ok = await worker.check_dependencies()
        if not deps_ok:
            return JSONResponse(
                status_code=503,
                content={
                    "status": "dependencies_unhealthy",
                    "worker_id": worker.worker_id,
                },
            )
        return JSONResponse(
            status_code=200,
            content={
                "status": "ready",
                "worker_id": worker.worker_id,
                "active_runs": worker.active_runs,
            },
        )

    @app.get("/metrics")
    async def get_metrics() -> Response:
        body, content_type = worker.metrics.render()
        return Response(content=body, media_type=content_type)

    return app
