# Horizontally Scalable Worker (`services/worker`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build, containerize, test, and live-verify `services/worker/` — a horizontally scalable LangGraph worker service consuming from Redis Streams consumer groups with pull-gated semaphore backpressure, Redis TTL heartbeats + `mesh workers ls` CLI, heartbeat-backed K8s liveness probes, graceful `SIGTERM` drain, and `SIGKILL` (`kill -9`) crash takeover guaranteeing at-least-once delivery with effectively-once graph progress.

**Architecture:** `WorkerService` runs a single pull-gated asyncio consumer loop acquiring an `asyncio.Semaphore(max_concurrency)` permit before calling `anext(queue.consume(topic, group))`, checks `GraphRunner.get_state()` before each run to automatically `resume()` interrupted checkpoints or `run()` fresh graphs, acknowledges only after completion/interrupt, publishes millisecond-TTL heartbeats to Redis (`mesh:workers:heartbeat:{worker_id}`), and co-hosts a lightweight FastAPI/uvicorn probe/metrics server on port `8081`. Deployed as a 2-replica Trivy-hardened Helm chart in `mesh-system`.

**Tech Stack:** Python 3.12, `asyncio`, `adapters[redis]` (`RedisStreamQueue`), `runtime` (`GraphRunner` + `AsyncPostgresSaver`), `events`, `config`, `db` (`alembic`), `fastapi`, `uvicorn`, `prometheus-client`, `pytest` + `pytest-asyncio`, Docker, Helm, k3d, AWS EC2 Spot, Trivy.

**Spec:** [docs/superpowers/specs/2026-12-01-scalable-worker-design.md](../../specs/2026-12-01-scalable-worker-design.md)

## Global Constraints

- Python `>=3.12`; `ruff check .`, `ruff format --check .`, `mypy . --strict`, and `pytest --cov=. --cov-fail-under=80` must pass on every modified/created package (`libs/config`, `libs/adapters`, `libs/runtime`, `services/worker`).
- Do **not** modify `libs/ports` or `libs/events`.
- **Never** ack a message before graph execution finishes (`COMPLETED`/`INTERRUPTED`).
- `WorkerService` passes `postgres=PostgresSettings(dsn=None)` to `AdapterRegistry` so each worker pod opens only one Redis pool and one Postgres pool (owned by `GraphRunner`).
- All manifests under `infra/worker/` must pass `trivy fs infra/` with 0 HIGH/CRITICAL findings (`automountServiceAccountToken: false`, `enableServiceLinks: false`, `runAsNonRoot: true`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `seccompProfile.type: RuntimeDefault`, explicit resource requests/limits).
- Never stage or delete pre-existing untracked files (`AGENTS.md`, `patch.py`, `patch_dockerfile.py`).
- After AWS Spot live verification, **always** run `make aws-down` and confirm 0 remaining `irm-sandbox` EC2 instances.

---

## File Map

- **Modify:**
  - `libs/config/config/settings.py` — `QueueSettings.visibility_timeout_seconds`, `WorkerSettings`, `AppSettings.worker`
  - `libs/config/tests/test_settings.py` — unit tests for new config fields
  - `config/env/ci.env` & `config/env/cluster.env` — `QUEUE__VISIBILITY_TIMEOUT_SECONDS=30`
  - `docs/config.md` — regenerated via `make config-docs`
  - `libs/adapters/src/adapters/redis_queue.py` — `autoclaim_count: int = 1`
  - `libs/adapters/src/adapters/registry.py` — wire `visibility_timeout` in `get_queue()`, add `get_redis_client()`
  - `libs/adapters/tests/test_registry.py` — tests for `visibility_timeout` wiring & `get_redis_client()`
  - `libs/runtime/runtime/runner.py` — add `async def check_health(self) -> bool`
  - `libs/runtime/tests/test_runner_postgres.py` — test `GraphRunner.check_health()`
  - `.github/workflows/ci.yml` — `services_worker` paths filter, Compose lifecycle, `docker-build` Trivy scan
  - `Makefile` — harden `backbone-up`, add `worker-build`, `backbone-migrate`, `worker-up`, `worker-down`, `workers-ls`
  - `services/scenario-runner/scripts/aws-deploy.sh` — inotify sysctl + `AWS_BOOTSTRAP_TARGETS`
  - `uv.lock` — updated for `services/worker`
- **Create:**
  - `services/worker/pyproject.toml`
  - `services/worker/README.md`
  - `services/worker/Dockerfile`
  - `services/worker/worker/__init__.py`
  - `services/worker/worker/py.typed`
  - `services/worker/worker/router.py`
  - `services/worker/worker/metrics.py`
  - `services/worker/worker/heartbeat.py`
  - `services/worker/worker/probe.py`
  - `services/worker/worker/service.py`
  - `services/worker/worker/cli.py`
  - `services/worker/worker/main.py`
  - `services/worker/examples/demo_kill9_takeover.py`
  - `services/worker/tests/test_worker_unit.py`
  - `services/worker/tests/test_worker_integration.py`
  - `infra/worker/Chart.yaml`
  - `infra/worker/values.yaml`
  - `infra/worker/values-local.yaml`
  - `infra/worker/templates/_helpers.tpl`
  - `infra/worker/templates/deployment.yaml`
  - `infra/worker/templates/service.yaml`

---

### Task 1: Shared-Library Seams (`libs/config`, `libs/adapters`, `libs/runtime`)

**Files:**
- Modify: `libs/config/config/settings.py`, `libs/config/tests/test_settings.py`, `config/env/ci.env`, `config/env/cluster.env`, `docs/config.md`
- Modify: `libs/adapters/src/adapters/redis_queue.py`, `libs/adapters/src/adapters/registry.py`, `libs/adapters/tests/test_registry.py`
- Modify: `libs/runtime/runtime/runner.py`, `libs/runtime/tests/test_runner_postgres.py`

**Interfaces:**
- Produces:
  - `config.settings.QueueSettings.visibility_timeout_seconds: float` (default `30.0`, `gt=0.0`)
  - `config.settings.WorkerSettings` (`worker_id`, `topic`, `consumer_group`, `max_concurrency`, `heartbeat_interval_seconds`, `heartbeat_ttl_seconds`, `shutdown_grace_seconds`, `event_routes`, `probe_host`, `probe_port`)
  - `config.settings.AppSettings.worker: WorkerSettings`
  - `adapters.redis_queue.RedisStreamQueue(..., autoclaim_count: int = 1)`
  - `adapters.registry.AdapterRegistry.get_redis_client() -> Redis`
  - `runtime.runner.GraphRunner.check_health() -> bool`

- [ ] **Step 1: Add `QueueSettings.visibility_timeout_seconds` & `WorkerSettings` in `libs/config`**

In `libs/config/config/settings.py`:
- In `QueueSettings`:
  ```python
  visibility_timeout_seconds: float = Field(default=30.0, gt=0.0)
  ```
- Add `WorkerSettings` right below `RuntimeSettings`:
  ```python
  class WorkerSettings(BaseModel):
      worker_id: str | None = None
      topic: str = "mesh.alerts.v1"
      consumer_group: str = "mesh-workers"
      max_concurrency: int = Field(default=5, ge=1)
      heartbeat_interval_seconds: float = Field(default=5.0, gt=0.0)
      heartbeat_ttl_seconds: float = Field(default=15.0, gt=0.0)
      shutdown_grace_seconds: float = Field(default=20.0, ge=0.0)
      event_routes: dict[str, str] = Field(
          default_factory=lambda: {"AlertReceived": "toy"}
      )
      probe_host: str = "0.0.0.0"
      probe_port: int = Field(default=8081, ge=1, le=65535)

      @model_validator(mode="after")
      def _validate_heartbeat_ttl_exceeds_interval(self) -> WorkerSettings:
          if self.heartbeat_ttl_seconds <= self.heartbeat_interval_seconds:
              raise ValueError(
                  "worker.heartbeat_ttl_seconds must be greater than worker.heartbeat_interval_seconds"
              )
          return self
  ```
- Attach `worker: WorkerSettings = Field(default_factory=WorkerSettings)` on `AppSettings`.
- Add `QUEUE__VISIBILITY_TIMEOUT_SECONDS=30` to `config/env/ci.env` and `config/env/cluster.env`.
- Regenerate `docs/config.md` via `make config-docs`.
- Add unit tests in `libs/config/tests/test_settings.py` covering defaults, env overrides, `visibility_timeout_seconds <= 0` rejection, and `heartbeat_ttl_seconds <= heartbeat_interval_seconds` rejection.

- [ ] **Step 2: Update `libs/adapters` (`redis_queue.py` + `registry.py`) and tests**

- In `libs/adapters/src/adapters/redis_queue.py`:
  - Add `autoclaim_count: int = 1` parameter to `RedisStreamQueue.__init__` (`self._autoclaim_count = autoclaim_count`) and pass `count=self._autoclaim_count` in `self._redis.xautoclaim(...)`.
- In `libs/adapters/src/adapters/registry.py`:
  - Pass `visibility_timeout=self._settings.queue.visibility_timeout_seconds` to both `InMemoryQueue(...)` and `RedisStreamQueue(...)` inside `get_queue()`.
  - Add:
    ```python
    def get_redis_client(self) -> Redis:
        """Return the initialized Redis client for shared Redis operations (e.g. heartbeats)."""
        if self._redis_client is None:
            raise RuntimeError("Redis client not initialized")
        return self._redis_client
    ```
- Add tests in `libs/adapters/tests/test_registry.py` asserting `visibility_timeout` wiring (both memory & redis) and `get_redis_client()` (initialized vs uninitialized).

- [ ] **Step 3: Add `GraphRunner.check_health()` in `libs/runtime/runtime/runner.py` and test**

In `libs/runtime/runtime/runner.py`:
```python
    async def check_health(self) -> bool:
        """Return True if the checkpointer Postgres connection pool responds to SELECT 1."""
        if self._pool is None:
            return False
        try:
            async with self._pool.connection() as conn, conn.cursor() as cur:
                await cur.execute("SELECT 1;")
                row = await cur.fetchone()
                return row is not None
        except Exception:  # noqa: BLE001
            return False
```
Add a test in `libs/runtime/tests/test_runner_postgres.py` verifying `check_health()` returns `False` before `start()`, `True` while running, and `False` after `stop()`.

- [ ] **Step 4: Run verification across `libs/config`, `libs/adapters`, `libs/runtime` and commit**

```bash
make deps-up && make db-migrate
(cd libs/config && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80)
(cd libs/adapters && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80)
(cd libs/runtime && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80)
```

---

### Task 2: `services/worker` Core Package, Heartbeats, Probes, CLI & Unit Tests

**Files:**
- Create: `services/worker/pyproject.toml`, `services/worker/README.md`
- Create: `services/worker/worker/{__init__.py,py.typed,router.py,metrics.py,heartbeat.py,probe.py,service.py,cli.py,main.py}`
- Test: `services/worker/tests/test_worker_unit.py`
- Modify: `uv.lock`

**Interfaces:**
- Consumes: `adapters.registry.AdapterRegistry`, `config.settings.AppSettings`, `events.unwrap`, `runtime.GraphRunner`, `runtime.GraphRegistry`, `runtime.RunStatus`, `runtime.ErrorKind`
- Produces:
  - `worker.router.EventRouter`, `sanitize_incident_id(incident_id: str) -> str`
  - `worker.metrics.WorkerMetrics` (`active_runs`, `max_concurrent_runs`, `messages_total`, `heartbeats_total`, `render()`)
  - `worker.heartbeat.HeartbeatRecord`, `HeartbeatStore`, `RedisHeartbeatStore`, `InMemoryHeartbeatStore`
  - `worker.probe.create_probe_app(...)` (`/healthz`, `/readyz`, `/metrics`)
  - `worker.service.WorkerService` (`start()`, `stop()`, `request_shutdown()`, `run_forever()`, `active_runs`, `is_heartbeat_fresh()`, `worker_id`)
  - `worker.cli.main(argv: list[str] | None = None) -> int` (`mesh workers ls [--redis-url ...] [--json]`)

- [ ] **Step 1: Scaffold `services/worker/pyproject.toml` and `README.md` and run `uv sync`**

Create `services/worker/pyproject.toml`:

```toml
[project]
name = "worker"
version = "0.1.0"
description = "Horizontally scalable LangGraph worker service for Incident Response Mesh"
readme = "README.md"
requires-python = ">=3.12"
dependencies = [
    "adapters[redis]",
    "config",
    "db",
    "events",
    "fastapi>=0.115.0",
    "ports",
    "prometheus-client>=0.21.0",
    "pydantic>=2.0.0",
    "runtime",
    "uvicorn[standard]>=0.32.0",
]

[project.scripts]
mesh = "worker.cli:main"

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.uv.sources]
adapters = { workspace = true }
config = { workspace = true }
db = { workspace = true }
events = { workspace = true }
ports = { workspace = true }
ports-testing = { workspace = true }
runtime = { workspace = true }

[dependency-groups]
dev = [
    "httpx>=0.27.0",
    "mypy>=1.9.0",
    "ports-testing",
    "pytest>=8.0.0",
    "pytest-asyncio>=0.23.0",
    "pytest-cov>=4.1.0",
    "ruff>=0.3.0",
    "tzdata>=2024.1",
]
```

Run `cd services/worker && uv sync --all-extras`.

- [ ] **Step 2: Implement `router.py`, `metrics.py`, `heartbeat.py`, `probe.py`, `service.py`, `cli.py`, `main.py`, `__init__.py`**

Key implementation contracts:
1. **`worker/router.py`:**
   - `sanitize_incident_id(incident_id: str) -> str`: replaces `:` with `-` and strips whitespace so `AlertReceived.incident_id="unassigned:<fp>"` becomes `"unassigned-<fp>"` cleanly for `runtime.make_thread_id()`.
   - `EventRouter.route(event: MeshEvent) -> RoutedEvent | None`: looks up `graph_name = self._routes.get(event.event_type)`; if found, returns `RoutedEvent(incident_id=sanitize_incident_id(event.incident_id), graph_name=graph_name, input_state={..., "incident_summary": ...})`.
2. **`worker/heartbeat.py`:**
   - Key format: `f"mesh:workers:heartbeat:{worker_id}"`.
   - `RedisHeartbeatStore.publish(record, ttl_seconds)` uses `await self._redis.set(key, record.model_dump_json(), px=max(1, int(ttl_seconds * 1000)))`.
   - `RedisHeartbeatStore.delete(worker_id)` calls `await self._redis.delete(key)`.
   - `RedisHeartbeatStore.list_workers()` scans `mesh:workers:heartbeat:*`, loads values, returns sorted `list[HeartbeatRecord]`.
3. **`worker/metrics.py`:**
   - `worker_active_runs` (Gauge), `worker_max_concurrent_runs` (Gauge), `worker_messages_total{outcome}` (Counter), `worker_heartbeats_total{outcome}` (Counter), plus `peak_active_runs: int` tracked atomically on every `active_runs` increment so tests can assert exact peak concurrency in addition to Prometheus `/metrics`.
4. **`worker/probe.py`:**
   - `GET /healthz`: `200 {"status": "ok", "worker_id": ..., "last_heartbeat_age_s": ...}` when `worker.is_heartbeat_fresh()` else `503 {"status": "stale_heartbeat", ...}`.
   - `GET /readyz`: `200 {"status": "ready", ...}` when `not worker.is_draining and worker.is_heartbeat_fresh() and await worker.check_dependencies()` else `503`.
   - `GET /metrics`: Prometheus exposition format.
5. **`worker/service.py`:**
   - `WorkerService`:
     - Opens `AdapterRegistry(settings.model_copy(update={"postgres": PostgresSettings(dsn=None)}))` (Redis-only!) when not injected, and `GraphRunner.from_settings(settings, graph_registry)` (single Postgres pool!).
     - Immediately writes initial heartbeat before starting the consume loop.
     - Pull-gated loop:
       ```python
       while not self._stop_event.is_set():
           acquired = await self._acquire_permit_or_stop()
           if not acquired:
               break
           msg = await self._next_message_or_stop(stream_iter)
           if msg is None:
               self._semaphore.release()
               break
           task = asyncio.create_task(self._handle_message(msg))
           self._in_flight.add(task)
           task.add_done_callback(self._in_flight.discard)
       ```
     - `_handle_message(msg)`:
       - Tracks `active_runs` (`inc()`/`dec()` + `peak_active_runs`) and ALWAYS releases `self._semaphore.release()` in `finally`.
       - Checks `state = await self._runner.get_state(routed.incident_id, routed.graph_name)`:
         - If `state is not None and bool(getattr(state, "next", ()))`: runs `await self._runner.resume(routed.incident_id, routed.graph_name)`.
         - Else: runs `await self._runner.run(routed.incident_id, routed.graph_name, routed.input_state)`.
       - Ack/nack strictly AFTER execution:
         - `COMPLETED` / `INTERRUPTED` → `await queue.ack(msg)`
         - `FAILED (TERMINAL)` → `await queue.nack(msg, requeue=False)`
         - `FAILED (RETRYABLE)` → `await queue.nack(msg, requeue=True)`
         - `asyncio.CancelledError` → `await asyncio.shield(queue.nack(msg, requeue=True))` (with brief timeout guard), record `shutdown_nacked`, re-raise!
     - Graceful shutdown on `stop_event`:
       - Waits `asyncio.wait(list(self._in_flight), timeout=shutdown_grace_seconds)`.
       - Cancels unfinished tasks and awaits `asyncio.gather(*pending, return_exceptions=True)` so every cancelled task executes its `nack(requeue=True)`.
       - Cancels heartbeat loop, deletes own Redis heartbeat key, shuts down uvicorn probe server (if enabled), stops `GraphRunner` and `AdapterRegistry`.
6. **`worker/cli.py`:**
   - `mesh workers ls [--redis-url URL] [--json]` reading `QUEUE__REDIS_URL` / `REDIS_URL` fallback `redis://localhost:6379/0`, rendering a clean aligned table (`WORKER_ID`, `TOPIC`, `GROUP`, `ACTIVE`, `CAP`, `LAST_SEEN`, `AGE_S`) or JSON array.
7. **`worker/main.py`:**
   - Installs `loop.add_signal_handler(signal.SIGTERM, service.request_shutdown)` and `SIGINT`, runs `await service.run_forever()`.

- [ ] **Step 3: Write unit tests in `services/worker/tests/test_worker_unit.py` and verify**

Cover:
- `EventRouter` routing, unrouted event, colon sanitization (`unassigned:<fp>` → `unassigned-<fp>`).
- Ack/nack matrix (`COMPLETED`, `INTERRUPTED`, `TERMINAL`, `RETRYABLE`, poison payload, unrouted event) using `InMemoryQueue` + fake runner.
- Probe `/healthz` (`503` before heartbeat, `200` when fresh, `503` when stale past TTL), `/readyz` (`503` when draining or backend unhealthy), `/metrics` exposition.
- `mesh workers ls` table and `--json` output (with mocked/in-memory records).

Run:
```bash
cd services/worker && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest tests/test_worker_unit.py -v
```

---

### Task 3: Real Redis + Real Postgres Integration Tests (All 5 ACs) & `kill -9` Demo Script

**Files:**
- Create: `services/worker/tests/test_worker_integration.py`
- Create: `services/worker/examples/demo_kill9_takeover.py`

**Interfaces:**
- Uses real Compose Redis (`redis://localhost:6379/0`) and Alembic-migrated Compose Postgres (`postgresql://irm_user:irm_password@localhost:5432/irm_db`).

- [ ] **Step 1: Implement all 5 AC integration tests in `services/worker/tests/test_worker_integration.py`**

1. **`test_two_replicas_process_100_messages_exactly_once` (AC #1):**
   - Publish 100 distinct `AlertReceived` events onto a unique Redis stream topic.
   - Start 2 `WorkerService` replicas sharing one consumer group (`mesh-workers-ac1`) with a fast graph recording `(incident_id, worker_id)` into a shared list.
   - Wait until all 100 complete; assert `len(processed) == 100`, `len(set(incident_ids)) == 100` (each processed by **exactly one** worker), both replicas processed `>= 1` message, and Redis `XPENDING` count == `0`.
2. **`test_semaphore_cap_5_respected_under_200_message_flood` (AC #3):**
   - Publish 200 distinct `AlertReceived` events onto Redis.
   - Start 1 `WorkerService` with `max_concurrency=5` running a graph node that sleeps `20ms` and records `metrics.active_runs._value.get()` (the live Prometheus Gauge!) on every entry.
   - Assert all 200 complete, `max(observed_gauge_values) == 5.0` (never `> 5.0`), and `metrics.peak_active_runs == 5`.
3. **`test_sigterm_checkpoints_nacks_and_other_worker_resumes` (AC #2):**
   - Use a 3-node toy graph (`gather -> analyze -> summarize`) tracking per-node execution counts in Redis (`HINCRBY counts:<incident_id> <node> 1`).
   - Worker A starts processing `inc-sigterm`: completes `gather` (count=1) and `analyze` (count=1), then blocks at the top of `summarize` signaling a Redis key `gate:entered_node3`.
   - Test triggers `worker_a.request_shutdown()` (same path as `SIGTERM`, with `shutdown_grace_seconds=0.3`, `visibility_timeout_seconds=0.5`).
   - Worker A exceeds drain deadline, cancels the in-flight task, calls `nack(requeue=True)`, and exits cleanly.
   - Worker B (started with unblocked `summarize`) reclaims the message after `visibility_timeout`, detects the Postgres checkpoint (`state.next == ('summarize',)`), calls `runner.resume()`, completes `summarize`, and acks.
   - Assert Redis node counters are **`{"gather": 1, "analyze": 1, "summarize": 1}`** (node 1 & node 2 never re-executed!) and `XPENDING == 0`.
4. **`test_sigkill_redelivers_to_surviving_worker_and_heartbeat_expires` (AC #4 + AC #5):**
   - Spawn Worker A as a real OS subprocess (`subprocess.Popen([sys.executable, "-m", "worker.main"])`) with short `visibility_timeout_seconds=1.0`, `heartbeat_interval_seconds=0.3`, `heartbeat_ttl_seconds=1.2`, and a test graph (`runtime` factory registered via `RUNTIME__GRAPHS`) that records node executions in Redis (`HINCRBY`) and blocks in `summarize` when `WORKER_BLOCK_SUMMARIZE=1`.
   - Start surviving Worker B in-process (or second subprocess) with `WORKER_BLOCK_SUMMARIZE=0` on the same topic & group.
   - Verify `mesh workers ls --json` returns **both** Worker A and Worker B!
   - Publish 1 `AlertReceived` event; wait until Worker A sets Redis key `gate:<incident_id>:node3` (confirming `gather=1, analyze=1` committed to Postgres).
   - Send **`os.kill(proc_a.pid, signal.SIGKILL)`** (`kill -9`!) and assert `proc_a.wait() == -signal.SIGKILL`.
   - Wait for surviving Worker B to reclaim the message after `visibility_timeout_seconds`, resume from Postgres checkpoint, and complete `summarize` — assert Redis node counters are **`{"gather": 1, "analyze": 1, "summarize": 1}`** and `XPENDING == 0`!
   - Wait past `heartbeat_ttl_seconds` (`1.5s`) and run `mesh workers ls --json` again — assert **only Worker B** remains (killed Worker A dropped off after TTL!).

- [ ] **Step 2: Create standalone `kill -9` demo script (`services/worker/examples/demo_kill9_takeover.py`)**

A self-contained runnable script executing two real OS worker subprocesses against Compose Redis + Postgres, printing live `mesh workers ls` output before & after `kill -9`, showing the `SIGKILL` mid-graph, and displaying the surviving worker resuming at node 3 with `gather=1, analyze=1, summarize=1`.

- [ ] **Step 3: Run full `services/worker` test suite and demo script**

```bash
make deps-up && make db-migrate
cd services/worker
uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80 -v
uv run python examples/demo_kill9_takeover.py
```

---

### Task 4: Hardened Dockerfile, 2-Replica Helm Chart (`infra/worker/`), CI, Makefile & AWS Sandbox Updates

**Files:**
- Create: `services/worker/Dockerfile`
- Create: `infra/worker/Chart.yaml`, `values.yaml`, `values-local.yaml`, `templates/_helpers.tpl`, `templates/deployment.yaml`, `templates/service.yaml`
- Modify: `.github/workflows/ci.yml`, `Makefile`, `services/scenario-runner/scripts/aws-deploy.sh`

- [ ] **Step 1: Create `services/worker/Dockerfile`**

```dockerfile
FROM python:3.12-slim

RUN apt-get update \
    && apt-get upgrade -y \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 app \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin app

WORKDIR /app

COPY pyproject.toml uv.lock ./
COPY config/env ./config/env
COPY libs ./libs
COPY services/worker ./services/worker

RUN pip install --no-cache-dir uv \
    && uv sync --frozen --no-dev --package worker \
    && chown -R 10001:10001 /app

USER 10001:10001
EXPOSE 8081

ENTRYPOINT ["/app/.venv/bin/python", "-m", "worker.main"]
```

- [ ] **Step 2: Create 2-replica Trivy-hardened Helm chart under `infra/worker/`**

- `Chart.yaml`: `name: mesh-worker`, `version: 0.1.0`, `appVersion: "0.1.0"`.
- `values.yaml` & `values-local.yaml`: `replicaCount: 2`, `image.repository: irm-registry:5000/worker`, `image.tag: local`, `service.port: 8081`, `terminationGracePeriodSeconds: 30`, `config` (`appEnv: cluster`, `redisUrl`, `visibilityTimeoutSeconds: "30"`, `topic: mesh.alerts.v1`, `consumerGroup: mesh-workers`, `maxConcurrency: "5"`, `heartbeatIntervalSeconds: "5"`, `heartbeatTtlSeconds: "15"`, `shutdownGraceSeconds: "20"`, `runtimeGraphs: '{"toy":"runtime.examples.toy_graph:build_toy_graph"}'`, `eventRoutes: '{"AlertReceived":"toy"}'`), `postgres.existingSecret: postgres-credentials`, `postgres.secretKey: POSTGRES_DSN`, `resources` requests/limits.
- `templates/deployment.yaml`: `automountServiceAccountToken: false`, `enableServiceLinks: false`, `runAsNonRoot: true`, UID/GID `10001`, `seccompProfile.type: RuntimeDefault`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `/tmp` `emptyDir`, `livenessProbe` on `GET :8081/healthz`, `readinessProbe` on `GET :8081/readyz`, Prometheus scrape annotations on `:8081/metrics`.
- `templates/service.yaml`: `ClusterIP` `worker` in `mesh-system` on port `8081`.

- [ ] **Step 3: Update `.github/workflows/ci.yml`, `Makefile`, and `services/scenario-runner/scripts/aws-deploy.sh`**

- `.github/workflows/ci.yml`:
  - Add `services_worker` filter under `detect-changes`.
  - Add `matrix.package == 'services_worker'` to Compose start & teardown steps.
  - Extend `docker-build` to trigger on `services_worker` and build + Trivy-scan `services/worker/Dockerfile`.
- `Makefile`:
  - Harden `backbone-up` with `kubectl rollout status statefulset/postgres -n mesh-system --timeout=3m && kubectl rollout status statefulset/redis -n mesh-system --timeout=3m`.
  - Add `worker-build` (`docker build -t localhost:5001/worker:local -f services/worker/Dockerfile . && docker push localhost:5001/worker:local`).
  - Add `backbone-migrate` (one-shot `kubectl run mesh-db-migrate -n mesh-system --rm -i --restart=Never --image=irm-registry:5000/worker:local --overrides=...` mounting `POSTGRES_DSN` from `postgres-credentials` and executing `/app/.venv/bin/python -m db.migrate upgrade`).
  - Add `worker-up` (`worker-build` + `backbone-migrate` + `helm upgrade --install mesh-worker infra/worker --namespace mesh-system --create-namespace -f infra/worker/values-local.yaml` + `kubectl rollout status deployment/worker -n mesh-system --timeout=3m`).
  - Add `worker-down` and `workers-ls` (`cd services/worker && uv run mesh workers ls`).
- `services/scenario-runner/scripts/aws-deploy.sh`:
  - Add `sysctl -w fs.inotify.max_user_instances=1024 && sysctl -w fs.inotify.max_user_watches=524288` in cloud-init.
  - Support `AWS_BOOTSTRAP_TARGETS="${AWS_BOOTSTRAP_TARGETS:-cluster-up backbone-up ingestor-up worker-up monitoring-up victim-up chaos-up}"`.

- [ ] **Step 4: Validate Helm, YAML, shell scripts, and Trivy**

```bash
helm lint infra/worker -f infra/worker/values-local.yaml
helm template mesh-worker infra/worker -n mesh-system -f infra/worker/values-local.yaml >/dev/null
bash -n services/scenario-runner/scripts/aws-deploy.sh
python3 -c "import yaml; yaml.safe_load(open('.github/workflows/ci.yml'))"
```

---

### Task 5: Full Local Verification + Live AWS EC2 Spot 2-Replica `kill -9` Takeover + Immediate Teardown

- [ ] **Step 1: Phase 1 — Local, Docker & Security Gates (ALL MUST PASS BEFORE AWS)**
  - Run `ruff check`, `ruff format --check`, `mypy --strict`, `pytest --cov=. --cov-fail-under=80` across `libs/config`, `libs/adapters`, `libs/runtime`, `services/worker` (against real Compose Redis + Postgres).
  - Run `services/worker/examples/demo_kill9_takeover.py` and capture verbatim `kill -9` takeover transcript.
  - Build `docker build -t worker:test -f services/worker/Dockerfile .`, run Trivy image scan (`0` HIGH/CRITICAL), run `uv run scripts/security-audit.py` (`0` `pip-audit` CVEs), and run dockerized `trivy fs infra/worker/` (`0` HIGH/CRITICAL).
- [ ] **Step 2: Phase 2 — Live AWS EC2 Spot 2-Replica Helm Verification & `kill -9` Takeover**
  - Provision low-cost AWS Spot sandbox: `AWS_BOOTSTRAP_TARGETS="cluster-up backbone-up worker-up" make aws-up` (fallback `INSTANCE_TYPE=t3.xlarge` if needed).
  - Verify 2/2 `worker-*` pods `Running` & `Ready` in `mesh-system`, check `/healthz`, `/readyz`, `/metrics`, and run `kubectl exec -n mesh-system deploy/worker -- /app/.venv/bin/mesh workers ls` showing both replicas live.
  - Publish an `AlertReceived` event onto `mesh.alerts.v1` and kill one worker pod (`kill -9` / force delete), verifying seamless takeover & completion by the surviving replica + stale killed worker dropping off `mesh workers ls` after TTL.
  - **MANDATORY CLEANUP:** Immediately run `make aws-down` and verify `aws ec2 describe-instances --filters "Name=tag:Name,Values=irm-sandbox" "Name=instance-state-name,Values=pending,running,stopping,stopped"` returns empty (`0` instances).
- [ ] **Step 3: Push `feature/scalable-worker` and open PR against `main`** (recording both the `kill -9` demo transcript and the required distributed-systems claim verbatim in the PR description).
