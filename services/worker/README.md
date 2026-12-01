# Incident Response Mesh — Worker Service (`services/worker`)

Horizontally scalable, crash-resilient LangGraph worker service consuming events from Redis Streams consumer groups, enforcing pull-gated concurrency limits via `asyncio.Semaphore`, publishing TTL heartbeats to Redis, serving Kubernetes probes and Prometheus metrics on `:8081`, and persisting per-node checkpoints in PostgreSQL.

## Crash-Consistency Guarantee

> **The ack-after-completion + checkpoint-resume combination means at-least-once delivery with effectively-once graph progress.**

- Messages are **never** acknowledged until LangGraph execution finishes (`COMPLETED` or `INTERRUPTED`).
- On graceful `SIGTERM`, the worker stops fetching, drains in-flight runs up to `WORKER__SHUTDOWN_GRACE_SECONDS`, and calls shielded `queue.nack(msg, requeue=True)` on any run cancelled at the deadline while preserving completed node checkpoints in PostgreSQL.
- On sudden `SIGKILL` (`kill -9`), the unacknowledged message remains in Redis Streams' Pending Entries List (PEL), is reclaimed by a surviving replica via `XAUTOCLAIM` after `QUEUE__VISIBILITY_TIMEOUT_SECONDS`, and resumes from the last committed Postgres checkpoint without re-executing completed nodes.

## Configuration

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `APP_ENV` | `local` | Environment overlay (`local`, `ci`, `cluster`). |
| `QUEUE__BACKEND` | `memory` (`redis` in `ci`/`cluster`) | Queue adapter backend. |
| `QUEUE__REDIS_URL` | `None` | Redis connection URL (required when `QUEUE__BACKEND=redis`). |
| `QUEUE__VISIBILITY_TIMEOUT_SECONDS` | `30.0` | Idle time before `XAUTOCLAIM` redelivers an unacked PEL entry. |
| `POSTGRES__DSN` | `None` | Secret key name pointing to Postgres DSN env var (e.g. `POSTGRES_DSN`). |
| `RUNTIME__GRAPHS` | `{}` | JSON mapping of `graph_name -> module:factory`. |
| `WORKER__WORKER_ID` | `<hostname>-<short-uuid>` | Unique worker identifier (Pod name in Kubernetes). |
| `WORKER__TOPIC` | `mesh.alerts.v1` | Redis Streams topic to consume. |
| `WORKER__CONSUMER_GROUP` | `mesh-workers` | Consumer group shared across replicas. |
| `WORKER__MAX_CONCURRENCY` | `5` | Pull-gated semaphore cap on concurrent graph runs. |
| `WORKER__HEARTBEAT_INTERVAL_SECONDS` | `5.0` | Heartbeat refresh interval. |
| `WORKER__HEARTBEAT_TTL_SECONDS` | `15.0` | Redis key TTL (`PX`) and `/healthz` staleness bound. |
| `WORKER__SHUTDOWN_GRACE_SECONDS` | `20.0` | Drain timeout on `SIGTERM` before cancelling and requeuing. |
| `WORKER__EVENT_ROUTES` | `{"AlertReceived":"toy"}` | JSON mapping of `event_type -> graph_name`. |
| `WORKER__PROBE_HOST` | `0.0.0.0` | Probe/metrics HTTP bind host. |
| `WORKER__PROBE_PORT` | `8081` | Probe/metrics HTTP port (`/healthz`, `/readyz`, `/metrics`). |

## Running Locally

```bash
# Start Redis + Postgres and run Alembic migrations
make deps-up && make db-migrate

# Run the worker
cd services/worker
APP_ENV=ci \
POSTGRES_DSN=postgresql://irm_user:irm_password@localhost:5432/irm_db \
RUNTIME__GRAPHS='{"toy":"runtime.examples.toy_graph:build_toy_graph"}' \
uv run python -m worker.main
```

## Inspecting Live Workers (`mesh workers ls`)

```bash
cd services/worker
uv run mesh workers ls
uv run mesh workers ls --redis-url redis://localhost:6379/0 --json
```

## Running the `kill -9` Takeover Demo

```bash
make deps-up && make db-migrate
cd services/worker && uv run python examples/demo_kill9_takeover.py
```

## Running Tests & Quality Gates

```bash
make deps-up && make db-migrate
cd services/worker
uv run ruff check .
uv run ruff format --check .
uv run mypy . --strict
uv run pytest --cov=. --cov-fail-under=80 -v
```
