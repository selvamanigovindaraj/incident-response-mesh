# Horizontally Scalable Worker (`services/worker`) — Design Spec

**Date:** 2026-12-01  
**Branch:** `feature/scalable-worker`  
**Status:** Approved for planning

## 1. Purpose & Scope

`services/worker/` turns `libs/runtime`'s `GraphRunner` into a horizontally scalable, crash-resilient distributed worker. Multiple worker replicas consume events from a shared Redis Streams consumer group via the `Queue` port, enforce pull-based concurrency limits with an `asyncio.Semaphore`, dispatch events to registered LangGraph graphs, publish periodic TTL heartbeats to Redis (observable via `mesh workers ls` and backing the Kubernetes liveness probe), drain cleanly on `SIGTERM`, and guarantee **at-least-once delivery with effectively-once graph progress** across both graceful `SIGTERM` drains and sudden `SIGKILL` (`kill -9`) crashes.

### In Scope
- New workspace service `services/worker/` (`worker`):
  - Pull-gated asyncio consumer loop acquiring an `asyncio.Semaphore(max_concurrency)` slot *before* calling `anext(queue.consume(topic, group))` so backpressure prevents fetching beyond capacity.
  - Config-driven `EventRouter` mapping `event.event_type -> graph_name` (and sanitizing colon-delimited pre-incident IDs such as `unassigned:<fp>` to valid LangGraph thread IDs).
  - Crash-consistent execution: inspect `runner.get_state()` before invoking; resume from Postgres checkpoint if pending `next` nodes exist, else start fresh; **ack only after** graph finishes (`COMPLETED`/`INTERRUPTED`) — never ack-then-run.
  - Graceful `SIGTERM` shutdown: stop fetching, wait up to `shutdown_grace_seconds` for in-flight runs, cancel unfinished runs (preserving per-node Postgres checkpoints), call shielded `queue.nack(msg, requeue=True)` so surviving replicas resume them, delete own heartbeat key, close pools.
  - Redis TTL heartbeats (`mesh:workers:heartbeat:{worker_id}`) + `mesh workers ls` CLI (`[project.scripts] mesh = "worker.cli:main"`).
  - Co-hosted lightweight HTTP server on port `8081`: `GET /healthz` (heartbeat-freshness K8s liveness probe), `GET /readyz` (not draining + Redis/Postgres healthy), `GET /metrics` (Prometheus `worker_active_runs` gauge and counters).
  - Committed runnable `kill -9` takeover demo (`services/worker/examples/demo_kill9_takeover.py`).
- Surgical shared-library seams:
  - `libs/config`: `QueueSettings.visibility_timeout_seconds`, `WorkerSettings`, `ci.env`/`cluster.env` updates, `docs/config.md` sync.
  - `libs/adapters`: `RedisStreamQueue.autoclaim_count = 1`, `AdapterRegistry.get_queue()` wiring `visibility_timeout`, and `AdapterRegistry.get_redis_client()`.
  - `libs/runtime`: `GraphRunner.check_health() -> bool`.
- Hardened non-root `services/worker/Dockerfile` and 2-replica Trivy-clean Helm chart `infra/worker/` (`mesh-system`), CI `services_worker` test + Trivy `docker-build` scan, `Makefile` targets (`backbone-migrate`, `worker-build`, `worker-up`, `worker-down`, `workers-ls`), and live AWS EC2 Spot 2-replica `kill -9` verification + immediate teardown (`make aws-down`).

### Out of Scope
- Dedup/DLQ policy tuning (3.3).
- Distributed incident ownership / fencing leases (3.4 / 3.5).
- Real Phase 5 agent graphs.
- Changes to `libs/ports` or `libs/events`.

---

## 2. Architecture & Crash-Consistency Flow

```mermaid
flowchart LR
    REDIS[("Redis Streams\nmesh.alerts.v1\ngroup: mesh-workers")] -->|"Pull only when\nSemaphore slot held"| CON["Worker Consumer Loop\n(max_concurrency cap)"]
    CON -->|"events.unwrap + EventRouter"| HAND["Task Handler\n(active_runs gauge)"]
    HAND -->|"1. get_state()?"| PG[("Postgres 16\ncheckpoint.*")]
    HAND -->|"2a. pending next -> resume()\n2b. fresh -> run()"| GR["GraphRunner\n(libs/runtime)"]
    GR --> PG
    HAND -->|"3a. COMPLETED/INTERRUPTED -> ack()\n3b. RETRYABLE or SIGTERM -> nack(requeue=True)\n3c. TERMINAL/poison -> nack(requeue=False)"| REDIS
    HB["Heartbeat Coroutine\n(every interval, PX ttl)"] -->|"SET mesh:workers:heartbeat:{id}"| REDIS
    HB --> PROBE["HTTP :8081\n/healthz (liveness)\n/readyz, /metrics"]
    CLI["mesh workers ls"] -->|"SCAN mesh:workers:heartbeat:*"| REDIS
```

### Core Distributed-Systems Claim
> **The ack-after-completion + checkpoint-resume combination means at-least-once delivery with effectively-once graph progress.**

- A message is never acknowledged before its LangGraph execution reaches a terminal/interrupted outcome.
- If a worker dies via `SIGKILL` (`kill -9`) or hits its `SIGTERM` drain deadline mid-graph, LangGraph has already committed checkpoints for every completed node in PostgreSQL (`checkpoint.checkpoints`), and the unacknowledged message stays in Redis Streams' Pending Entries List (PEL).
- After `visibility_timeout_seconds`, a surviving replica reclaims the message via `XAUTOCLAIM`, sees pending `next` nodes in `runner.get_state()`, and calls `runner.resume()` — completing the remaining nodes without re-executing completed ones, then acknowledging the message.

---

## 3. Worker Service Design (`services/worker/`)

### 3.1 Package Layout

| File | Responsibility |
| :--- | :--- |
| `pyproject.toml` | Workspace package `worker`; runtime deps `adapters[redis]`, `config`, `db`, `events`, `ports`, `runtime`, `fastapi`, `uvicorn[standard]`, `prometheus-client`, `pydantic`; `[project.scripts] mesh = "worker.cli:main"`. |
| `worker/__init__.py` | Public exports. |
| `worker/py.typed` | PEP 561 marker. |
| `worker/router.py` | `EventRouter` mapping `event.event_type -> graph_name`, sanitizing `:` in pre-incident IDs (`unassigned:<fp>` → `unassigned-<fp>`), building graph input dict. |
| `worker/metrics.py` | `WorkerMetrics` (`worker_active_runs`, `worker_max_concurrent_runs`, `worker_messages_total{outcome}`, `worker_heartbeats_total{outcome}`) on an injectable `CollectorRegistry`. |
| `worker/heartbeat.py` | `HeartbeatRecord`, `HeartbeatStore` (`Redis` `SET ... PX` / `DELETE` / `SCAN`), and `InMemoryHeartbeatStore` for unit tests. |
| `worker/probe.py` | FastAPI app (`GET /healthz`, `GET /readyz`, `GET /metrics`) served on `probe_host:probe_port` (default `0.0.0.0:8081`). |
| `worker/service.py` | `WorkerService`: pull-gated semaphore consumer loop, crash-consistent handler (`get_state` → `resume`/`run` → `ack`/`nack`), periodic heartbeat task, graceful `SIGTERM` drain, probe lifecycle. |
| `worker/cli.py` | `mesh` CLI (`mesh workers ls [--redis-url ...] [--json]`). |
| `worker/main.py` | Entrypoint (`python -m worker.main`) wiring `SIGTERM`/`SIGINT` to `WorkerService.request_shutdown()`. |
| `examples/demo_kill9_takeover.py` | Standalone 2-process `kill -9` takeover & `mesh workers ls` TTL demo script. |
| `Dockerfile` | Non-root `python:3.12-slim` image (UID `10001`), read-only rootfs safe. |
| `README.md` | Worker architecture, config vars, `mesh workers ls`, and `kill -9` demo instructions. |

### 3.2 Concurrency & Pull-Gated Backpressure (`worker/service.py`)
- Uses `asyncio.Semaphore(settings.worker.max_concurrency)`.
- Consumer loop acquires a semaphore slot **before** awaiting `anext(stream_iter)`.
- Both `semaphore.acquire()` and `anext(stream_iter)` race cleanly against `stop_event.wait()` so shutdown interrupts idle polling immediately without waiting for new messages or leaking semaphore permits.
- Each fetched message spawns a tracked `asyncio.Task` whose `finally` block decrements `worker_active_runs`, removes the task from `in_flight`, and calls `semaphore.release()`.

### 3.3 Ack / Nack & Graceful `SIGTERM` Drain Rules
- **Envelope decode failure (poison message):** `await queue.nack(msg, requeue=False)` (`invalid_message`).
- **Unrouted event type:** `await queue.ack(msg)` (`unrouted`).
- **Graph `COMPLETED` or `INTERRUPTED`:** `await queue.ack(msg)` (`completed` / `resumed_completed` / `interrupted`).
- **Graph `FAILED (ErrorKind.TERMINAL)`:** `await queue.nack(msg, requeue=False)` (`terminal_error`).
- **Graph `FAILED (ErrorKind.RETRYABLE)`:** `await queue.nack(msg, requeue=True)` (`retryable_error`).
- **`SIGTERM` drain deadline expired (`asyncio.CancelledError` in task):** Shielded `await queue.nack(msg, requeue=True)` (`shutdown_nacked`) so surviving workers reclaim and resume from Postgres checkpoint.
- **Graceful shutdown sequence:**
  1. Set `stop_event` (consumer loop stops pulling; `/readyz` returns `503`).
  2. `asyncio.wait(in_flight, timeout=shutdown_grace_seconds)`.
  3. Cancel any remaining tasks after deadline and await their `CancelledError` nack cleanup.
  4. Stop heartbeat loop and `await heartbeat_store.delete(worker_id)`.
  5. Stop probe server, `GraphRunner`, and `AdapterRegistry`.

### 3.4 Heartbeat & Liveness Probe (`worker/heartbeat.py`, `worker/probe.py`)
- Redis key: `mesh:workers:heartbeat:{worker_id}` with JSON value:
  `{"worker_id", "hostname", "topic", "group", "active_runs", "max_concurrency", "started_at", "last_seen"}` and millisecond TTL `PX = int(heartbeat_ttl_seconds * 1000)`.
- Worker publishes an initial heartbeat immediately on startup before entering the consume loop so `/healthz` transitions to `200` right away.
- `GET /healthz`: returns `200` iff at least one heartbeat has succeeded and `(time.monotonic() - last_heartbeat_monotonic) <= heartbeat_ttl_seconds`; otherwise `503`.
- `GET /readyz`: returns `200` iff not draining, heartbeat is fresh, `await registry.check_redis_health()` is `True`, and `await runner.check_health()` is `True`; otherwise `503`.
- `GET /metrics`: Prometheus exposition format.

---

## 4. Shared-Library Seams

### 4.1 `libs/config` (`libs/config/config/settings.py`)
- `QueueSettings`: add `visibility_timeout_seconds: float = Field(default=30.0, gt=0.0)`.
- `WorkerSettings(BaseModel)`:
  - `worker_id: str | None = None`
  - `topic: str = "mesh.alerts.v1"`
  - `consumer_group: str = "mesh-workers"`
  - `max_concurrency: int = Field(default=5, ge=1)`
  - `heartbeat_interval_seconds: float = Field(default=5.0, gt=0.0)`
  - `heartbeat_ttl_seconds: float = Field(default=15.0, gt=0.0)` (model validator enforces `heartbeat_ttl_seconds > heartbeat_interval_seconds`)
  - `shutdown_grace_seconds: float = Field(default=20.0, ge=0.0)`
  - `event_routes: dict[str, str] = Field(default_factory=lambda: {"AlertReceived": "toy"})`
  - `probe_host: str = "0.0.0.0"`
  - `probe_port: int = Field(default=8081, ge=1, le=65535)`
- Add `worker: WorkerSettings = Field(default_factory=WorkerSettings)` on `AppSettings`.
- Update `config/env/ci.env` and `config/env/cluster.env` with `QUEUE__VISIBILITY_TIMEOUT_SECONDS=30`, regenerate `docs/config.md` via `make config-docs`.

### 4.2 `libs/adapters`
- `RedisStreamQueue.__init__`: add `autoclaim_count: int = 1` and pass `count=self._autoclaim_count` to `xautoclaim` so failover never prefetches past a worker's semaphore capacity.
- `AdapterRegistry.get_queue()`: pass `visibility_timeout=self._settings.queue.visibility_timeout_seconds` to both `RedisStreamQueue` and `InMemoryQueue`.
- `AdapterRegistry.get_redis_client() -> Redis`: returns the active Redis client (raising `RuntimeError` if not initialized) so `HeartbeatStore` reuses the pool cleanly.

### 4.3 `libs/runtime`
- `GraphRunner.check_health() -> bool`: executes `SELECT 1` on `self._pool` and returns `True` / `False` cleanly. `WorkerService` constructs `AdapterRegistry` with `postgres=PostgresSettings(dsn=None)` (Redis-only) so each worker pod opens only one Redis pool and one Postgres pool (owned by `GraphRunner`).

---

## 5. Container, Helm, CI & Live AWS Spot Verification

- **`services/worker/Dockerfile`:** `python:3.12-slim` + `apt-get upgrade -y`, `uv sync --frozen --no-dev --package worker`, non-root UID/GID `10001`, `EXPOSE 8081`, `ENTRYPOINT ["/app/.venv/bin/python", "-m", "worker.main"]`.
- **`infra/worker/` (`mesh-worker` Helm chart):**
  - `replicaCount: 2`, namespace `mesh-system`, `terminationGracePeriodSeconds: 30`.
  - Full Trivy hardening (`automountServiceAccountToken: false`, `enableServiceLinks: false`, `runAsNonRoot: true`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `seccompProfile.type: RuntimeDefault`, `/tmp` `emptyDir`, CPU/memory requests & limits).
  - Mounts `POSTGRES_DSN` from existing `postgres-credentials` Secret (`infra/backbone`), sets `APP_ENV=cluster`, `RUNTIME__GRAPHS`, `WORKER__*`, `QUEUE__VISIBILITY_TIMEOUT_SECONDS`.
  - `livenessProbe` on `GET :8081/healthz`, `readinessProbe` on `GET :8081/readyz`, Prometheus annotations on `:8081/metrics`.
- **`.github/workflows/ci.yml`:** Add `services_worker` paths filter, start/teardown `docker compose` for `services_worker`, extend `docker-build` to build & Trivy-scan `services/worker/Dockerfile`.
- **`Makefile` & `aws-deploy.sh`:**
  - `Makefile`: harden `backbone-up` (`kubectl rollout status`), add `worker-build`, `backbone-migrate` (runs `/app/.venv/bin/python -m db.migrate upgrade` in-cluster via one-shot `kubectl run` using `irm-registry:5000/worker:local` and `postgres-credentials` Secret so it works on AWS EC2 without host `uv`), `worker-up`, `worker-down`, `workers-ls`.
  - `aws-deploy.sh`: set `fs.inotify.max_user_instances=1024` & `fs.inotify.max_user_watches=524288` in cloud-init; add `AWS_BOOTSTRAP_TARGETS` override (defaulting to full stack including `backbone-migrate worker-up`).
- **Verification & Acceptance Criteria:**
  - Unit tests (`test_worker_unit.py`): router, colon sanitization, ack/nack matrix, `/healthz` fresh vs. stale, `/readyz` draining, `mesh workers ls` formatting.
  - Real Redis + Real Postgres integration tests (`test_worker_integration.py`):
    1. 2 replicas, 1 consumer group, 100 messages → each processed by exactly one worker, `XPENDING == 0`.
    2. `SIGTERM` during active run → checkpoint + nack → surviving worker resumes without re-running node 1 (`gather=1, analyze=1, summarize=1`).
    3. 200-message flood with cap 5 → all 200 complete, peak `worker_active_runs` gauge `<= 5` (and reaches `5`).
    4. Real OS subprocess `SIGKILL` (`kill -9`) mid-graph → redelivered after `visibility_timeout` to surviving worker, resumes from Postgres checkpoint (`gather=1, analyze=1, summarize=1`).
    5. Live heartbeats visible in `mesh workers ls`; killed worker drops off after TTL.
  - **Live AWS EC2 Spot verification:** Deploy 2-replica `mesh-worker` to AWS (`AWS_BOOTSTRAP_TARGETS="cluster-up backbone-up worker-up" make aws-up`, where `worker-up` runs `worker-build` → `backbone-migrate` → Helm deploy), verify 2/2 pods `Running` + `/healthz` + `mesh workers ls`, publish live `AlertReceived` event onto `mesh.alerts.v1`, execute in-cluster `kill -9` takeover, capture live transcript for PR description, and **immediately run `make aws-down`** confirming `0` remaining EC2 instances.
