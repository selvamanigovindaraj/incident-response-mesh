# Alertmanager Ingestor (`services/ingestor`)

Front-door FastAPI service for the Incident Response Mesh. Receives Prometheus Alertmanager v4 webhooks, verifies the Bearer token, validates and normalizes firing alerts into canonical `AlertReceived` wire events (`libs/events`), and publishes them idempotently to Redis stream `mesh.alerts.v1`.

## Endpoints

| Method & Path | Auth | Description |
| :--- | :--- | :--- |
| `POST /webhook/alertmanager` | `Authorization: Bearer <token>` | Accepts Alertmanager v4 grouped webhook payloads; publishes one `AlertReceived` per firing alert (ignores `resolved` with `200`). Returns `401` on auth failure and `400` with structured JSON error on malformed payloads. |
| `GET /healthz` | None | Liveness probe (`200 {"status": "ok"}`). |
| `GET /readyz` | None | Readiness probe — pings Redis when `queue.backend == "redis"` (`200` / `503`). |
| `GET /metrics` | None | Prometheus counters (`ingestor_webhooks_total`, `ingestor_alerts_processed_total`, `ingestor_webhook_errors_total`). |

## Configuration

| Environment Variable | Required | Description |
| :--- | :--- | :--- |
| `APP_ENV` | No | Environment overlay (`ci` or `cluster`; defaults to in-memory queue when unset). |
| `INGESTOR__WEBHOOK_TOKEN` | Yes | Secret key name referencing the webhook Bearer token (e.g. `INGESTOR_WEBHOOK_TOKEN`; set automatically by `APP_ENV=cluster`). |
| `INGESTOR_WEBHOOK_TOKEN` | Yes | Bearer token secret value resolved via `SecretRef` (startup fails closed if unset or empty). |
| `QUEUE__BACKEND` | No | Queue backend (`memory` or `redis`). |
| `QUEUE__REDIS_URL` | When `redis` | Redis connection URL (e.g. `redis://localhost:6379/0`). |
| `QUEUE__DEDUP_WINDOW_SECONDS` | No | Bus-level idempotency deduplication window in seconds (default `300`, `3600` in `cluster` overlay). |
| `INGESTOR_LISTEN_HOST` / `INGESTOR_LISTEN_PORT` | No | Uvicorn bind host/port (defaults `0.0.0.0:8080`). |
| `LOG_LEVEL` | No | Python logging level (default `INFO`). |

## Observing Events on the Bus (`mesh.alerts.v1`)

Inspect all events currently on the stream:

```bash
kubectl exec -n mesh-system redis-0 -- redis-cli XRANGE mesh.alerts.v1 - +
```

Tail new events in real time as chaos alerts fire (or run `make bus-tail`):

```bash
kubectl exec -n mesh-system redis-0 -- redis-cli XREAD BLOCK 0 STREAMS mesh.alerts.v1 0-0
```

## Running Locally

```bash
make deps-up
cd services/ingestor
APP_ENV=ci INGESTOR__WEBHOOK_TOKEN=INGESTOR_WEBHOOK_TOKEN INGESTOR_WEBHOOK_TOKEN=dev-token uv run python -m ingestor.main
```

## Deploying to Kubernetes (Helm)

```bash
make ingestor-up
```
