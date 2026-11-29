# Alertmanager Ingestor Service (`services/ingestor`) — Design Spec

**Date:** 2026-11-29  
**Branch:** `feature/alertmanager-ingestor`  
**Status:** Approved for planning

## 1. Purpose & Scope

`services/ingestor` is the front door of the Incident Response Mesh. It receives Prometheus Alertmanager v4 webhook payloads, validates and authenticates them, normalizes each firing alert into a canonical `AlertReceived` wire event (`libs/events`), and publishes each event onto the `mesh.alerts.v1` Redis Streams bus with idempotent deduplication.

### In Scope
- FastAPI service at `services/ingestor/` exposing:
  - `POST /webhook/alertmanager`
  - `GET /healthz` (liveness)
  - `GET /readyz` (readiness, checking Redis connectivity when `queue.backend == "redis"`)
  - `GET /metrics` (Prometheus exposition format)
- Alertmanager v4 grouped-payload parsing using the 0.3 fixtures under `services/scenario-runner/tests/fixtures/alerts/` as integration test inputs, emitting one `AlertReceived` event per firing alert instance.
- Pure normalization: severity mapping (`Severity`), workload-first `service` and `namespace` label extraction, and 2.1 SHA-256 fingerprinting via `domain.compute_fingerprint`.
- Bus-level idempotency keyed by `<fingerprint>:<startsAt_utc>` via configurable `QueueSettings.dedup_window_seconds` wired into `AdapterRegistry` → `RedisStreamQueue`.
- Constant-time Bearer token authentication on `POST /webhook/alertmanager` resolved via `libs/config` `SecretRef` (`INGESTOR_WEBHOOK_TOKEN`), failing closed at startup if unset/empty.
- Surgical additions in `libs/config` (`QueueSettings.dedup_window_seconds`, `IngestorSettings`) and `libs/adapters` (`AdapterRegistry.get_queue` dedup wiring + `AdapterRegistry.check_redis_health`).
- Non-root container image (`services/ingestor/Dockerfile`), Trivy-hardened Helm chart (`infra/ingestor/`), Alertmanager receiver rewiring (`infra/monitoring/values-local.yaml`) using a mounted Kubernetes Secret, CI test + `docker-build` Trivy scan (`.github/workflows/ci.yml`), and low-cost AWS EC2 Spot sandbox deployment (`aws-deploy.sh` / `aws-teardown.sh` / `Makefile`).
- Live end-to-end verification on AWS (`make chaos RUN=pod-kill` → Alertmanager → `services/ingestor` → Redis stream `mesh.alerts.v1`), documented CLI stream-tail command, live capture recorded in PR description, and immediate AWS teardown after verification.

### Out of Scope
- Incident creation, correlation, or triage logic (belongs to the downstream triage worker).
- Evidence gathering or alert enrichment (belongs to agents).
- Rate limiting (deferred to milestone 6.4).
- New `AlertResolved` wire event type in `libs/events` (resolved alerts are acknowledged with HTTP `200` and counted via metrics).

---

## 2. Architecture & Data Flow

```mermaid
flowchart LR
    AM["Alertmanager (monitoring)"] -->|"POST /webhook/alertmanager\nAuthorization: Bearer <secret>"| ING["services/ingestor (mesh-system)"]
    ING -->|"1. Auth check (401)"| AUTH["BearerAuth"]
    ING -->|"2. Atomic JSON + Pydantic validation (400)"| VAL["AlertmanagerWebhookPayload"]
    ING -->|"3. Normalize firing alerts\n(skip resolved)"| NORM["normalizer.py + domain.compute_fingerprint"]
    NORM -->|"4. events.wrap(AlertReceived, idempotency_key)"| BUS["Queue Port (RedisStreamQueue)"]
    BUS -->|"SET NX PX dedup + XADD"| REDIS[("Redis 7 AOF\nstream: mesh.alerts.v1")]
```

### Design Principles
- **Keep it thin:** Zero business logic, zero Postgres/Kubernetes/external-API calls.
- **Hexagonal boundaries:** `services/ingestor` depends only on `config`, `domain`, `events`, `ports`, and `adapters` (`AdapterRegistry`), leaving `libs/ports` and `libs/events` completely untouched.
- **Atomic batch validation:** Validate the entire incoming JSON body and every alert object before publishing a single event so malformed payloads never partially publish.

---

## 3. Service Package Layout (`services/ingestor/`)

| File | Responsibility |
| :--- | :--- |
| `pyproject.toml` | Workspace package `ingestor`; runtime deps `config`, `domain`, `events`, `adapters`, `ports`, `fastapi`, `uvicorn[standard]`, `prometheus-client`; dev deps `pytest`, `pytest-asyncio`, `pytest-cov`, `httpx`, `mypy`, `ruff`. |
| `ingestor/schemas.py` | Alertmanager v4 webhook Pydantic models (`AlertmanagerAlert`, `AlertmanagerWebhookPayload`). |
| `ingestor/normalizer.py` | Pure stateless normalization, severity mapping, workload-first `service` extraction, 2.1 fingerprinting, and `AlertReceived` + `idempotency_key` construction. |
| `ingestor/auth.py` | Constant-time Bearer token check (`hmac.compare_digest`) and `401` structured error response. |
| `ingestor/metrics.py` | `prometheus_client` counters on an injectable `CollectorRegistry` + exposition helper. |
| `ingestor/app.py` | FastAPI `create_app(...)` factory, lifespan (`AdapterRegistry` start/stop + fail-closed token resolution), routes (`/webhook/alertmanager`, `/healthz`, `/readyz`, `/metrics`), structured error handling. |
| `ingestor/main.py` | Thin CLI entrypoint (`python -m ingestor.main`) serving uvicorn on `0.0.0.0:8080`. |
| `Dockerfile` | Non-root `python:3.12-slim` image running `/app/.venv/bin/python -m ingestor.main`. |
| `README.md` | Service overview, env vars, local run, and CLI commands to tail/inspect `mesh.alerts.v1`. |

---

## 4. Wire Mapping, Normalization & Error Contracts

### 4.1 Alertmanager Webhook Schema (`ingestor/schemas.py`)
- `AlertmanagerAlert` (`ConfigDict(frozen=True, extra="ignore")`):
  - `status: Literal["firing", "resolved"]`
  - `labels: dict[str, str]`
  - `annotations: dict[str, str] = Field(default_factory=dict)`
  - `startsAt: datetime` — must be timezone-aware ISO-8601 (normalized to UTC)
  - `endsAt: datetime | None = None`
  - `generatorURL: str | None = None`
  - `fingerprint: str | None = None`
- `AlertmanagerWebhookPayload` (`ConfigDict(frozen=True, extra="ignore")`):
  - `alerts: list[AlertmanagerAlert]` (required; may be empty `[]`, which returns `200 {"status": "ok", "accepted": 0, "ignored": 0}`). Model validator ensures every alert has a non-empty `alertname` after merging `commonLabels` underneath `alert.labels`.
  - `receiver: str | None = None`
  - `status: Literal["firing", "resolved"] | None = None`
  - `groupLabels: dict[str, str] = Field(default_factory=dict)`
  - `commonLabels: dict[str, str] = Field(default_factory=dict)`
  - `commonAnnotations: dict[str, str] = Field(default_factory=dict)`
  - `groupKey: str | None = None`
  - `version: str | None = None`

### 4.2 Normalization Rules (`ingestor/normalizer.py`)
1. **Merged labels/annotations:** `merged_labels = {**common_labels, **alert.labels}` and `merged_annotations = {**common_annotations, **alert.annotations}` (alert-specific values take precedence).
2. **Severity mapping** (`merged_labels.get("severity")`, `.strip().lower()`):
   - `"critical"`, `"sev1"`, `"p1"`, `"emergency"`, `"fatal"` → `Severity.SEV1`
   - `"high"`, `"error"`, `"sev2"`, `"p2"` → `Severity.SEV2`
   - `"warning"`, `"warn"`, `"medium"`, `"sev3"`, `"p3"` → `Severity.SEV3`
   - `"info"`, `"informational"`, `"low"`, `"debug"`, `"sev4"`, `"p4"` → `Severity.SEV4`
   - Missing or unrecognized → `Severity.SEV3`
3. **Namespace extraction:** first non-empty trimmed value among `alert.labels["namespace"]`, `common_labels["namespace"]`, `group_labels["namespace"]`, else `"default"`.
4. **Workload-first `service` extraction:** first non-empty trimmed value in `merged_labels` from key priority:
   `deployment` → `statefulset` → `daemonset` → `app` → `app_kubernetes_io_name` → `container` → `service` → `pod` → `job` → `"unknown"`.
   - On the 0.3 fixture `KubeDeploymentReplicasMismatch.json`, this resolves `frontend-proxy` (for `KubeDeploymentReplicasMismatch`) and `fraud-detection` (for `KubePodCrashLooping`) rather than collapsing both onto `prometheus-kube-state-metrics`.
5. **Fingerprint (2.1 rule):** Construct `domain.SourceAlert(alertname=..., namespace=..., service=..., fired_at=fired_at_utc, labels=merged_labels, annotations=merged_annotations)` and compute `fingerprint = domain.compute_fingerprint(source_alert)`.
6. **Event & Envelope fields:**
   - `fired_at_iso = events.format_utc_timestamp(fired_at_utc)`
   - `idempotency_key = f"{fingerprint}:{fired_at_iso}"`
   - `event_id = str(uuid5(NAMESPACE_URL, f"irm:alert-received:{idempotency_key}"))`
   - `incident_id = f"unassigned:{fingerprint}"`
   - `causation_id = f"alertmanager:{am_fp}:{fired_at_iso}"` (where `am_fp` is trimmed non-empty `alert.fingerprint`, falling back to `group_key` or `fingerprint`)
   - `produced_by = settings.service_name` (`"ingestor"`)
   - `occurred_at = received_at_utc`
   - Envelope via `events.wrap(event, trace_context=trace_ctx, idempotency_key=idempotency_key)` where `trace_ctx` forwards inbound W3C `traceparent`/`tracestate` headers if present.
   - Published to `events.topic_for_event(event)` (`"mesh.alerts.v1"`).

### 4.3 Resolved Alerts Handling
- Alerts with `status == "resolved"` are not published as `AlertReceived`.
- Each resolved alert increments `ingestor_alerts_processed_total{outcome="ignored_resolved"}` and is reported in the `200 OK` response `ignored` count so Alertmanager treats delivery as acknowledged without retrying.

### 4.4 Authentication & Error Responses
- **Auth (`POST /webhook/alertmanager`):**
  - Requires `Authorization: Bearer <token>` (case-insensitive `Bearer` scheme) matching startup-resolved `INGESTOR_WEBHOOK_TOKEN` via `hmac.compare_digest`.
  - Failure returns HTTP `401` with `WWW-Authenticate: Bearer`, body `{"error": {"code": "unauthorized", "message": "Invalid or missing bearer token"}}`, increments `ingestor_webhook_errors_total{reason="unauthorized"}` and `ingestor_webhooks_total{outcome="unauthorized"}`, publishes nothing.
  - Startup fails closed (`RuntimeError`) if `settings.ingestor.webhook_token` is `None` or resolves to an empty/whitespace string.
- **Malformed Payload (`POST /webhook/alertmanager`):**
  - Body parsed manually (`await request.body()` → `json.loads` → `AlertmanagerWebhookPayload.model_validate`) so invalid JSON and Pydantic validation failures both return HTTP `400` (not FastAPI's default `422`) with:
    ```json
    {
      "error": {
        "code": "invalid_payload",
        "message": "Malformed Alertmanager webhook payload",
        "details": ["..."]
      }
    }
    ```
  - Increments `ingestor_webhook_errors_total{reason="malformed_json" | "validation_error"}` and `ingestor_webhooks_total{outcome="invalid_payload"}`; zero events published.
- **Bus Failure:**
  - Any unexpected exception from `queue.publish(...)` increments `ingestor_webhook_errors_total{reason="publish_error"}` and `ingestor_webhooks_total{outcome="publish_error"}` and returns HTTP `503` so Alertmanager retries.

### 4.5 Observability & Probes
- `GET /healthz`: `200 {"status": "ok"}` (no external I/O).
- `GET /readyz`: calls `await registry.check_redis_health()` → `200 {"status": "ready"}` or `503 {"status": "not_ready"}`.
- `GET /metrics`: Prometheus exposition format (`CONTENT_TYPE_LATEST`) exposing:
  - `ingestor_webhooks_total{outcome}` (`accepted`, `unauthorized`, `invalid_payload`, `publish_error`)
  - `ingestor_alerts_processed_total{outcome}` (`published`, `ignored_resolved`)
  - `ingestor_webhook_errors_total{reason}` (`unauthorized`, `malformed_json`, `validation_error`, `publish_error`)

---

## 5. Shared-Library Changes

### 5.1 `libs/config`
- `QueueSettings`: add `dedup_window_seconds: float = Field(default=300.0, ge=0.0)`.
- `IngestorSettings(BaseModel)`: add `webhook_token: SecretRef | None = None`.
- `AppSettings`: add `ingestor: IngestorSettings = Field(default_factory=IngestorSettings)`.
- Environment overlays:
  - `config/env/ci.env`: add `QUEUE__DEDUP_WINDOW_SECONDS=300`.
  - `config/env/cluster.env`: add `QUEUE__DEDUP_WINDOW_SECONDS=3600` (matching Alertmanager `repeat_interval: 1h`) and `INGESTOR__WEBHOOK_TOKEN=INGESTOR_WEBHOOK_TOKEN`.
- Because `ci.env` and `cluster.env` declare `POSTGRES__DSN=POSTGRES_DSN` for DB-backed services while `services/ingestor` is intentionally stateless (Redis-only), `services/ingestor` loads its settings with `postgres=PostgresSettings(dsn=None)` so `AdapterRegistry.start()` never attempts to resolve `POSTGRES_DSN` or open a Postgres pool.
- Regenerate `docs/config.md` via `make config-docs`.

### 5.2 `libs/adapters`
- `AdapterRegistry.get_queue()`:
  - Pass `dedup_window=self._settings.queue.dedup_window_seconds` and `max_deliveries=self._settings.queue.max_deliveries` to `RedisStreamQueue`.
  - Pass `dedup_window=self._settings.queue.dedup_window_seconds` to `InMemoryQueue`.
- `AdapterRegistry.check_redis_health() -> bool`:
  - Returns `True` when `queue.backend == "memory"`.
  - Executes `await self._redis_client.ping()` and returns `bool(res)` (returning `False` on connection/timeout error) when `queue.backend == "redis"`.

---

## 6. Deployment, Alertmanager, CI & Low-Cost AWS Spot Sandbox

### 6.1 Container Image (`services/ingestor/Dockerfile`)
- Base: `python:3.12-slim` with `apt-get update && apt-get upgrade -y && rm -rf /var/lib/apt/lists/*`.
- Copies `pyproject.toml`, `uv.lock`, `config/env`, `libs`, and `services/ingestor`.
- Installs via `uv sync --frozen --no-dev --package ingestor`.
- Creates non-root user `app` (`10001:10001`), sets `USER 10001:10001`, `EXPOSE 8080`, `ENTRYPOINT ["/app/.venv/bin/python", "-m", "ingestor.main"]` (read-only rootfs safe).

### 6.2 Helm Chart (`infra/ingestor/`)
- `Chart.yaml` (`mesh-ingestor` `0.1.0`), `values.yaml`, `values-local.yaml`, `templates/_helpers.tpl`, `templates/deployment.yaml`, `templates/service.yaml`.
- Hardened for `trivy fs infra/`: `automountServiceAccountToken: false`, `runAsNonRoot: true`, `runAsUser: 10001`, `runAsGroup: 10001`, `seccompProfile.type: RuntimeDefault`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `/tmp` `emptyDir`, CPU/memory requests & limits.
- Mounts `INGESTOR_WEBHOOK_TOKEN` via `secretKeyRef` from `existingSecret: ingestor-webhook-token` (`key: token`). No token literals committed anywhere in git.
- Service `ingestor` (`ClusterIP`, port `8080`) in `mesh-system`.

### 6.3 Alertmanager Receiver Rewiring (`infra/monitoring/values-local.yaml`)
- Adds `alertmanager.alertmanagerSpec.secrets: ["ingestor-webhook-token"]`.
- Sets `alertmanager.config.route.receiver: 'mesh-ingestor'`.
- Adds receiver `mesh-ingestor`:
  - `url: 'http://ingestor.mesh-system.svc.cluster.local:8080/webhook/alertmanager'`
  - `send_resolved: true`
  - `http_config.authorization`: `type: Bearer`, `credentials_file: /etc/alertmanager/secrets/ingestor-webhook-token/token`
- Retains `echo-webhook` receiver definition (unused by default) for ad-hoc debugging.

### 6.4 Low-Cost AWS Spot Sandbox (`services/scenario-runner/scripts/aws-deploy.sh`, `aws-teardown.sh`, `Makefile`)
- Keeps the single-EC2-Spot + k3d architecture (zero EKS control-plane cost; ~$0.04–$0.05/hr Spot, <$0.05 for a full E2E verification run followed by immediate teardown).
- Updates `aws-deploy.sh`:
  - `INSTANCE_TYPE="${INSTANCE_TYPE:-t3a.xlarge}"` (overridable; 4 vCPU / 16 GB RAM Spot to run full OpenTelemetry Demo + Prometheus + Alertmanager + Chaos Mesh + Backbone + Ingestor cleanly).
  - Resolves Ubuntu 22.04 AMI dynamically via AWS SSM (`/aws/service/canonical/ubuntu/server/22.04/stable/current/amd64/hvm/ebs-gp2/ami-id`) instead of a hardcoded AMI ID.
  - Passes `--instance-initiated-shutdown-behavior terminate` so the 3-hour dead-man switch (`shutdown -P +180`) terminates the instance and EBS volume cleanly.
  - Excludes `.venv`, `**/__pycache__`, `.mypy_cache`, `.pytest_cache` from `rsync`.
  - Runs `make cluster-up backbone-up ingestor-up monitoring-up victim-up chaos-up`.
- Fixes `aws-teardown.sh`: replaces `rm -f "~/.ssh/$KEY_NAME.pem"` with `rm -f "$HOME/.ssh/$KEY_NAME.pem"`.
- Adds `Makefile` targets: `ingestor-secret`, `ingestor-build`, `ingestor-up`, `ingestor-down`, `bus-tail`, `aws-up`, `aws-down`; wires `monitoring-up` to run `ingestor-secret`.

### 6.5 CI Updates (`.github/workflows/ci.yml`)
- Adds `services_ingestor` to `detect-changes`.
- Starts/tears down `docker compose` for `services_ingestor` so real Redis integration tests execute in CI.
- Extends `docker-build` to build and Trivy-scan `services/ingestor/Dockerfile` (`--exit-code 1 --severity HIGH,CRITICAL`) whenever `services_ingestor` changes.

---

## 7. Verification & Acceptance Criteria Mapping

| Acceptance Criterion | Verification Method |
| :--- | :--- |
| All 0.3 fixture payloads accepted → correct `AlertReceived` events on bus (real Redis) | `services/ingestor/tests/test_redis_integration.py` loads every `*.json` under `services/scenario-runner/tests/fixtures/alerts/`, POSTs with valid token, reads & unwraps from real Redis stream `mesh.alerts.v1` via both raw `redis-py` and `RedisStreamQueue.consume()`. |
| Same webhook POSTed twice → exactly one event | `test_redis_integration.py` POSTs the 0.3 fixture twice (plus duplicate delivery with different `groupKey`) and asserts exact single entry per alert instance on `mesh.alerts.v1`; verifies a changed `startsAt` publishes a new event. |
| Malformed payload → `400` structured error, nothing published, error metric incremented | `test_webhook_api.py` covers invalid JSON, missing/invalid fields, naive timestamps, and partial-bad batches; asserts HTTP `400`, structured `error` JSON, zero queued messages, and incremented `ingestor_webhook_errors_total` on `/metrics`. |
| Missing/wrong bearer token → `401` | `test_webhook_api.py` covers missing header, wrong scheme, empty/wrong token → HTTP `401`, `WWW-Authenticate: Bearer`, incremented error metric, zero queued messages; live AWS in-cluster curl check also confirms `401`. |
| End-to-end on cluster: `make chaos RUN=pod-kill` → event observable on bus + CLI stream-tail doc + PR demo | Live AWS Spot sandbox (`make aws-up`) deploys full stack, executes `make chaos RUN=pod-kill`, captures live `AlertReceived` entries from `mesh.alerts.v1` via `kubectl exec -n mesh-system redis-0 -- redis-cli XRANGE mesh.alerts.v1 - +` / `XREAD BLOCK 0 STREAMS mesh.alerts.v1 0-0`, documents CLI in `services/ingestor/README.md`, records live output in PR description, then immediately runs `make aws-down` and confirms AWS termination. |
| Repo security & quality gates | `ruff check .`, `ruff format --check .`, `mypy . --strict`, `pytest --cov=. --cov-fail-under=80` on `libs/config`, `libs/adapters`, `services/ingestor`; `uv run scripts/security-audit.py` (pip-audit + `trivy fs infra/`); `docker build` + `trivy image`. |
