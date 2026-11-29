# Alertmanager Ingestor Service (`services/ingestor`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build, containerize, deploy, and live-verify `services/ingestor` — the FastAPI Alertmanager webhook front door that validates, authenticates, normalizes, and idempotently publishes `AlertReceived` events onto Redis stream `mesh.alerts.v1`, including realtime `make chaos RUN=pod-kill` verification on a low-cost AWS EC2 Spot sandbox.

**Architecture:** Thin hexagonal FastAPI service wired via `AppSettings` (`libs/config`), `AdapterRegistry` (`libs/adapters`), `compute_fingerprint` (`libs/domain`), and `AlertReceived`/`wrap`/`topic_for_event` (`libs/events`). Idempotency reuses `RedisStreamQueue`'s atomic Redis `SET NX PX` deduplication with a newly configurable `queue.dedup_window_seconds`, while leaving `libs/ports` and `libs/events` completely untouched. Deployed via a Trivy-hardened Helm chart into `mesh-system` and wired as Alertmanager's default receiver via a mounted Kubernetes Secret.

**Tech Stack:** Python 3.12, FastAPI, Uvicorn, Pydantic v2, `prometheus-client`, `redis.asyncio`, `httpx`, `pytest` + `pytest-asyncio`, Docker, Helm, k3d, AWS EC2 Spot (`aws-deploy.sh` / `aws-teardown.sh`), GitHub Actions, Trivy, Gitleaks.

**Spec:** [docs/superpowers/specs/2026-11-29-alertmanager-ingestor-design.md](../../specs/2026-11-29-alertmanager-ingestor-design.md)

## Global Constraints

- Python `>=3.12`; `ruff check .`, `ruff format --check .`, `mypy . --strict`, and `pytest --cov=. --cov-fail-under=80` must pass on every modified/created package (`libs/config`, `libs/adapters`, `services/ingestor`).
- Do **not** modify `libs/ports` or `libs/events`.
- `services/ingestor` is stateless (Redis-only): always construct `AppSettings` with `postgres=PostgresSettings(dsn=None)` so `ci.env`/`cluster.env`'s `POSTGRES__DSN` never triggers Postgres connections.
- Never commit secret/token literals anywhere in git (`gitleaks` and `trivy fs infra/` run in CI).
- All Kubernetes manifests under `infra/` must pass `trivy fs infra/` with zero HIGH/CRITICAL issues (`automountServiceAccountToken: false`, `runAsNonRoot: true`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `seccompProfile.type: RuntimeDefault`, explicit resource requests/limits).
- Never stage or delete pre-existing untracked files (`AGENTS.md`, `patch.py`, `patch_dockerfile.py`).
- After AWS Spot live chaos verification, **always** run `make aws-down` and verify zero running `irm-sandbox` instances.

---

## File Map

- **Modify:**
  - `libs/config/config/settings.py` — `QueueSettings.dedup_window_seconds`, `IngestorSettings`, `AppSettings.ingestor`
  - `libs/config/tests/test_settings.py` — unit tests for new config fields
  - `config/env/ci.env` — `QUEUE__DEDUP_WINDOW_SECONDS=300`
  - `config/env/cluster.env` — `QUEUE__DEDUP_WINDOW_SECONDS=3600`, `INGESTOR__WEBHOOK_TOKEN=INGESTOR_WEBHOOK_TOKEN`
  - `docs/config.md` — regenerated via `make config-docs`
  - `libs/adapters/src/adapters/registry.py` — pass `dedup_window`/`max_deliveries` in `get_queue()`, add `check_redis_health()`
  - `libs/adapters/tests/test_registry.py` — tests for `dedup_window` wiring and `check_redis_health()`
  - `infra/monitoring/values-local.yaml` — mount `ingestor-webhook-token` secret, rewire default receiver to `mesh-ingestor`
  - `Makefile` — `ingestor-secret`, `ingestor-build`, `ingestor-up`, `ingestor-down`, `bus-tail`, `aws-up`, `aws-down`, `monitoring-up` secret hook
  - `.github/workflows/ci.yml` — `services_ingestor` filter, Compose startup/teardown, `docker-build` Trivy scan for `services/ingestor/Dockerfile`
  - `services/scenario-runner/scripts/aws-deploy.sh` — low-cost `t3a.xlarge` Spot default, SSM AMI lookup, terminate-on-shutdown, lean `rsync`, full stack bootstrap
  - `services/scenario-runner/scripts/aws-teardown.sh` — fix quoted `$HOME` key cleanup
  - `uv.lock` — updated for `services/ingestor` workspace package
- **Create:**
  - `services/ingestor/pyproject.toml`
  - `services/ingestor/ingestor/__init__.py`
  - `services/ingestor/ingestor/py.typed`
  - `services/ingestor/ingestor/schemas.py`
  - `services/ingestor/ingestor/normalizer.py`
  - `services/ingestor/ingestor/auth.py`
  - `services/ingestor/ingestor/metrics.py`
  - `services/ingestor/ingestor/app.py`
  - `services/ingestor/ingestor/main.py`
  - `services/ingestor/Dockerfile`
  - `services/ingestor/README.md`
  - `services/ingestor/tests/test_normalizer.py`
  - `services/ingestor/tests/test_webhook_api.py`
  - `services/ingestor/tests/test_redis_integration.py`
  - `infra/ingestor/Chart.yaml`
  - `infra/ingestor/values.yaml`
  - `infra/ingestor/values-local.yaml`
  - `infra/ingestor/templates/_helpers.tpl`
  - `infra/ingestor/templates/deployment.yaml`
  - `infra/ingestor/templates/service.yaml`

---

### Task 1: Config & Adapter Dedup/Health Seams (`libs/config` + `libs/adapters`)

**Files:**
- Modify: `libs/config/config/settings.py:22-86`
- Modify: `config/env/ci.env`
- Modify: `config/env/cluster.env`
- Modify: `docs/config.md`
- Test: `libs/config/tests/test_settings.py`
- Modify: `libs/adapters/src/adapters/registry.py:86-105`
- Test: `libs/adapters/tests/test_registry.py`

**Interfaces:**
- Produces:
  - `config.settings.QueueSettings.dedup_window_seconds: float` (default `300.0`, `ge=0.0`)
  - `config.settings.IngestorSettings(BaseModel)` with `webhook_token: SecretRef | None = None`
  - `config.settings.AppSettings.ingestor: IngestorSettings`
  - `adapters.registry.AdapterRegistry.get_queue(key: str = "default") -> Queue` configured with `settings.queue.dedup_window_seconds` and `settings.queue.max_deliveries`
  - `async def AdapterRegistry.check_redis_health(self) -> bool`

- [ ] **Step 1: Write failing tests in `libs/config/tests/test_settings.py`**

Append to `libs/config/tests/test_settings.py`:

```python
def test_queue_dedup_window_default_and_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.delenv("QUEUE__DEDUP_WINDOW_SECONDS", raising=False)
    settings = AppSettings(service_name="test-service")
    assert settings.queue.dedup_window_seconds == 300.0

    monkeypatch.setenv("QUEUE__DEDUP_WINDOW_SECONDS", "-1")
    with pytest.raises(ValidationError):
        AppSettings(service_name="test-service")


def test_ingestor_webhook_token_parses_as_secret_ref(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from config.secrets import SecretRef

    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.setenv("INGESTOR__WEBHOOK_TOKEN", "INGESTOR_WEBHOOK_TOKEN")
    monkeypatch.setenv("INGESTOR_WEBHOOK_TOKEN", "super-secret-webhook-val")
    settings = AppSettings(service_name="ingestor")
    assert isinstance(settings.ingestor.webhook_token, SecretRef)
    assert settings.ingestor.webhook_token.key == "INGESTOR_WEBHOOK_TOKEN"
    assert "super-secret-webhook-val" not in repr(settings)


def test_cluster_env_overlay_sets_ingestor_and_dedup_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("APP_ENV", "cluster")
    monkeypatch.delenv("QUEUE__DEDUP_WINDOW_SECONDS", raising=False)
    monkeypatch.delenv("INGESTOR__WEBHOOK_TOKEN", raising=False)
    settings = AppSettings(service_name="ingestor")
    assert settings.queue.dedup_window_seconds == 3600.0
    assert settings.ingestor.webhook_token is not None
    assert settings.ingestor.webhook_token.key == "INGESTOR_WEBHOOK_TOKEN"
```

- [ ] **Step 2: Run `libs/config` tests to verify failure**

Run: `cd libs/config && uv run pytest tests/test_settings.py -v`  
Expected: FAIL (`AttributeError: 'QueueSettings' object has no attribute 'dedup_window_seconds'` / `'AppSettings' object has no attribute 'ingestor'`).

- [ ] **Step 3: Implement `libs/config` changes and env overlays**

Update `libs/config/config/settings.py`:
- In `QueueSettings`:
  ```python
  class QueueSettings(BaseModel):
      backend: Literal["redis", "memory"] = "memory"
      redis_url: str | None = None
      max_deliveries: int = 3
      dedup_window_seconds: float = Field(default=300.0, ge=0.0)
  ```
- Add `IngestorSettings` right below `ObservabilitySettings`:
  ```python
  class IngestorSettings(BaseModel):
      webhook_token: SecretRef | None = None
  ```
- Add field on `AppSettings`:
  ```python
      ingestor: IngestorSettings = Field(default_factory=IngestorSettings)
  ```

Update `config/env/ci.env`:
```dotenv
QUEUE__BACKEND=redis
QUEUE__REDIS_URL=redis://localhost:6379/0
QUEUE__DEDUP_WINDOW_SECONDS=300
LOCKS__BACKEND=redis
LOCKS__REDIS_URL=redis://localhost:6379/0
POSTGRES__DSN=POSTGRES_DSN
```

Update `config/env/cluster.env`:
```dotenv
QUEUE__BACKEND=redis
QUEUE__REDIS_URL=redis://redis.mesh-system.svc.cluster.local:6379/0
QUEUE__DEDUP_WINDOW_SECONDS=3600
LOCKS__BACKEND=redis
LOCKS__REDIS_URL=redis://redis.mesh-system.svc.cluster.local:6379/0
POSTGRES__DSN=POSTGRES_DSN
INGESTOR__WEBHOOK_TOKEN=INGESTOR_WEBHOOK_TOKEN
```

Regenerate `docs/config.md`:
Run: `make config-docs`

- [ ] **Step 4: Run `libs/config` checks**

Run:
```bash
cd libs/config && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80
```
Expected: All PASS.

- [ ] **Step 5: Write failing tests in `libs/adapters/tests/test_registry.py`**

Append to `libs/adapters/tests/test_registry.py`:

```python
@pytest.mark.asyncio
async def test_registry_passes_dedup_window_and_health_check_memory() -> None:
    settings = _settings(
        queue={"backend": "memory", "dedup_window_seconds": 42.0},
        locks={"backend": "memory"},
    )
    async with AdapterRegistry(settings) as registry:
        queue = registry.get_queue("mem_dedup")
        assert getattr(queue, "dedup_window", None) == 42.0
        assert await registry.check_redis_health() is True


@pytest.mark.asyncio
async def test_registry_passes_dedup_window_and_health_check_redis() -> None:
    settings = _settings(
        queue={
            "backend": "redis",
            "redis_url": REDIS_URL,
            "dedup_window_seconds": 120.0,
            "max_deliveries": 5,
        },
        locks={"backend": "redis", "redis_url": REDIS_URL},
    )
    async with AdapterRegistry(settings) as registry:
        queue = registry.get_queue("redis_dedup")
        assert getattr(queue, "_dedup_window", None) == 120.0
        assert getattr(queue, "_max_deliveries", None) == 5
        assert await registry.check_redis_health() is True

    # After stop, redis client is closed so health check returns False
    assert await registry.check_redis_health() is False
```

- [ ] **Step 6: Run `libs/adapters` tests to verify failure**

Ensure Redis/Postgres are up (`make deps-up`), then run:
`cd libs/adapters && uv run pytest tests/test_registry.py -v`  
Expected: FAIL (`AttributeError: 'AdapterRegistry' object has no attribute 'check_redis_health'`).

- [ ] **Step 7: Implement `libs/adapters/src/adapters/registry.py` changes**

In `libs/adapters/src/adapters/registry.py`, update `get_queue` and add `check_redis_health`:

```python
    def get_queue(self, key: str = "default") -> Queue:
        """Get or instantiate a Queue per settings.queue.backend."""
        if key not in self._queues:
            if self._settings.queue.backend == "memory":
                from ports_testing.fakes import InMemoryQueue

                self._queues[key] = InMemoryQueue(
                    dedup_window=self._settings.queue.dedup_window_seconds
                )
            else:
                if not self._redis_client:
                    raise RuntimeError("Redis client not initialized")
                from adapters.redis_queue import RedisStreamQueue

                self._queues[key] = RedisStreamQueue(
                    self._redis_client,
                    dedup_window=self._settings.queue.dedup_window_seconds,
                    max_deliveries=self._settings.queue.max_deliveries,
                )
        return self._queues[key]

    async def check_redis_health(self) -> bool:
        """Return True if the queue backend is healthy (PING for Redis, True for memory)."""
        if self._settings.queue.backend == "memory":
            return True
        if self._redis_client is None:
            return False
        try:
            result = await self._redis_client.ping()
            return bool(result)
        except Exception:  # noqa: BLE001
            return False
```

- [ ] **Step 8: Run `libs/adapters` checks**

Run:
```bash
cd libs/adapters && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80
```
Expected: All PASS.

- [ ] **Step 9: Commit Task 1**

```bash
git add libs/config/config/settings.py libs/config/tests/test_settings.py config/env/ci.env config/env/cluster.env docs/config.md libs/adapters/src/adapters/registry.py libs/adapters/tests/test_registry.py
git commit -m "feat(config,adapters): add ingestor token setting, configurable queue dedup window, and redis health check"
```

---

### Task 2: `services/ingestor` Package Scaffold, Alertmanager Schemas & Pure Normalizer

**Files:**
- Create: `services/ingestor/pyproject.toml`
- Create: `services/ingestor/ingestor/__init__.py`
- Create: `services/ingestor/ingestor/py.typed`
- Create: `services/ingestor/ingestor/schemas.py`
- Create: `services/ingestor/ingestor/normalizer.py`
- Test: `services/ingestor/tests/test_normalizer.py`
- Modify: `uv.lock`

**Interfaces:**
- Consumes: `domain.SourceAlert`, `domain.Severity`, `domain.compute_fingerprint`, `events.AlertReceived`, `events.format_utc_timestamp`
- Produces:
  - `ingestor.schemas.AlertmanagerAlert`
  - `ingestor.schemas.AlertmanagerWebhookPayload`
  - `ingestor.normalizer.map_severity(raw: str | None) -> Severity`
  - `ingestor.normalizer.extract_namespace(alert_labels: Mapping[str, str], common_labels: Mapping[str, str], group_labels: Mapping[str, str]) -> str`
  - `ingestor.normalizer.extract_service(labels: Mapping[str, str]) -> str`
  - `ingestor.normalizer.normalize_alert(alert: AlertmanagerAlert, *, common_labels: Mapping[str, str], common_annotations: Mapping[str, str], group_labels: Mapping[str, str], group_key: str | None, received_at: datetime, service_name: str = "ingestor") -> tuple[AlertReceived, str]`

- [ ] **Step 1: Scaffold `services/ingestor/pyproject.toml`, `__init__.py`, `py.typed` and sync workspace**

Create `services/ingestor/pyproject.toml`:

```toml
[project]
name = "ingestor"
version = "0.1.0"
description = "Alertmanager webhook ingestor service for Incident Response Mesh"
readme = "README.md"
requires-python = ">=3.12"
dependencies = [
    "adapters",
    "config",
    "domain",
    "events",
    "fastapi>=0.115.0",
    "ports",
    "prometheus-client>=0.21.0",
    "pydantic>=2.0.0",
    "uvicorn[standard]>=0.32.0",
]

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.uv.sources]
adapters = { workspace = true }
config = { workspace = true }
domain = { workspace = true }
events = { workspace = true }
ports = { workspace = true }
ports-testing = { workspace = true }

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

Create empty `services/ingestor/ingestor/__init__.py` and `services/ingestor/ingestor/py.typed` and a placeholder `services/ingestor/README.md` (`# Alertmanager Ingestor Service` — expanded in Task 5 so Hatchling's `readme = "README.md"` resolves during `uv sync`).

Run: `cd services/ingestor && uv sync --all-extras`

- [ ] **Step 2: Write failing tests in `services/ingestor/tests/test_normalizer.py`**

Create `services/ingestor/tests/test_normalizer.py`:

```python
from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from domain import Severity, SourceAlert, compute_fingerprint
from pydantic import ValidationError

from ingestor.normalizer import (
    extract_namespace,
    extract_service,
    map_severity,
    normalize_alert,
)
from ingestor.schemas import AlertmanagerWebhookPayload

FIXTURE_PATH = (
    Path(__file__).resolve().parents[2]
    / "scenario-runner"
    / "tests"
    / "fixtures"
    / "alerts"
    / "KubeDeploymentReplicasMismatch.json"
)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("critical", Severity.SEV1),
        ("CRITICAL", Severity.SEV1),
        (" sev1 ", Severity.SEV1),
        ("p1", Severity.SEV1),
        ("emergency", Severity.SEV1),
        ("fatal", Severity.SEV1),
        ("high", Severity.SEV2),
        ("error", Severity.SEV2),
        ("sev2", Severity.SEV2),
        ("p2", Severity.SEV2),
        ("warning", Severity.SEV3),
        ("warn", Severity.SEV3),
        ("medium", Severity.SEV3),
        ("sev3", Severity.SEV3),
        ("p3", Severity.SEV3),
        ("info", Severity.SEV4),
        ("informational", Severity.SEV4),
        ("low", Severity.SEV4),
        ("debug", Severity.SEV4),
        ("sev4", Severity.SEV4),
        ("p4", Severity.SEV4),
        (None, Severity.SEV3),
        ("", Severity.SEV3),
        ("unknown-tier", Severity.SEV3),
    ],
)
def test_map_severity(raw: str | None, expected: Severity) -> None:
    assert map_severity(raw) == expected


def test_extract_service_workload_first_priority() -> None:
    # deployment wins over kube-state-metrics service label
    assert (
        extract_service(
            {
                "deployment": "frontend-proxy",
                "container": "kube-state-metrics",
                "service": "prometheus-kube-state-metrics",
            }
        )
        == "frontend-proxy"
    )
    # container wins over kube-state-metrics service label when deployment absent
    assert (
        extract_service(
            {
                "container": "fraud-detection",
                "pod": "fraud-detection-96d6ddb57-sw7hp",
                "service": "prometheus-kube-state-metrics",
            }
        )
        == "fraud-detection"
    )
    assert extract_service({"statefulset": "redis"}) == "redis"
    assert extract_service({"daemonset": "node-exporter"}) == "node-exporter"
    assert extract_service({"app": "checkout"}) == "checkout"
    assert extract_service({"app_kubernetes_io_name": "payment"}) == "payment"
    assert extract_service({"service": "cart"}) == "cart"
    assert extract_service({"pod": "worker-0"}) == "worker-0"
    assert extract_service({"job": "scrape-job"}) == "scrape-job"
    assert extract_service({}) == "unknown"


def test_extract_namespace_fallback_order() -> None:
    assert (
        extract_namespace({"namespace": "victim"}, {"namespace": "common"}, {})
        == "victim"
    )
    assert extract_namespace({}, {"namespace": "common"}, {"namespace": "grp"}) == "common"
    assert extract_namespace({}, {}, {"namespace": "grp"}) == "grp"
    assert extract_namespace({}, {}, {}) == "default"


def test_schema_rejects_missing_alertname_and_naive_starts_at() -> None:
    with pytest.raises(ValidationError):
        AlertmanagerWebhookPayload.model_validate(
            {
                "alerts": [
                    {
                        "status": "firing",
                        "labels": {"namespace": "victim"},
                        "startsAt": "2026-09-02T04:04:19.608Z",
                    }
                ]
            }
        )

    with pytest.raises(ValidationError):
        AlertmanagerWebhookPayload.model_validate(
            {
                "alerts": [
                    {
                        "status": "firing",
                        "labels": {"alertname": "TestAlert"},
                        "startsAt": "2026-09-02T04:04:19.608",
                    }
                ]
            }
        )


def test_normalize_03_fixture_matches_21_fingerprint_and_contract() -> None:
    raw = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    payload = AlertmanagerWebhookPayload.model_validate(raw)
    assert len(payload.alerts) == 2

    received_at = datetime(2026, 9, 2, 4, 5, 0, tzinfo=UTC)
    ev1, key1 = normalize_alert(
        payload.alerts[0],
        common_labels=payload.commonLabels,
        common_annotations=payload.commonAnnotations,
        group_labels=payload.groupLabels,
        group_key=payload.groupKey,
        received_at=received_at,
        service_name="ingestor",
    )
    ev2, key2 = normalize_alert(
        payload.alerts[1],
        common_labels=payload.commonLabels,
        common_annotations=payload.commonAnnotations,
        group_labels=payload.groupLabels,
        group_key=payload.groupKey,
        received_at=received_at,
        service_name="ingestor",
    )

    assert ev1.alertname == "KubeDeploymentReplicasMismatch"
    assert ev1.namespace == "victim"
    assert ev1.service == "frontend-proxy"
    assert ev1.severity == Severity.SEV3
    expected_fp1 = compute_fingerprint(
        SourceAlert(
            alertname="KubeDeploymentReplicasMismatch",
            namespace="victim",
            service="frontend-proxy",
            fired_at=ev1.fired_at,
        )
    )
    assert ev1.fingerprint == expected_fp1
    assert key1 == f"{expected_fp1}:2026-09-02T04:04:19.608000Z"
    assert ev1.incident_id == f"unassigned:{expected_fp1}"
    assert ev1.causation_id == "alertmanager:e7beca39d528f232:2026-09-02T04:04:19.608000Z"
    assert ev1.produced_by == "ingestor"

    assert ev2.alertname == "KubePodCrashLooping"
    assert ev2.namespace == "victim"
    assert ev2.service == "fraud-detection"
    assert ev2.severity == Severity.SEV1
    expected_fp2 = compute_fingerprint(
        SourceAlert(
            alertname="KubePodCrashLooping",
            namespace="victim",
            service="fraud-detection",
            fired_at=ev2.fired_at,
        )
    )
    assert ev2.fingerprint == expected_fp2
    assert key2 == f"{expected_fp2}:2026-09-02T03:59:19.608000Z"
    assert ev2.incident_id == f"unassigned:{expected_fp2}"
    assert ev2.causation_id == "alertmanager:4b41d24a6192f1e0:2026-09-02T03:59:19.608000Z"

    # Re-normalizing the exact same alert produces identical event_id and idempotency_key
    ev1_dup, key1_dup = normalize_alert(
        payload.alerts[0],
        common_labels=payload.commonLabels,
        common_annotations=payload.commonAnnotations,
        group_labels=payload.groupLabels,
        group_key=payload.groupKey,
        received_at=received_at,
        service_name="ingestor",
    )
    assert ev1_dup.event_id == ev1.event_id
    assert key1_dup == key1
```

- [ ] **Step 3: Run tests to verify failure**

Run: `cd services/ingestor && uv run pytest tests/test_normalizer.py -v`  
Expected: FAIL (`ModuleNotFoundError: No module named 'ingestor.normalizer'`).

- [ ] **Step 4: Implement `ingestor/schemas.py` and `ingestor/normalizer.py`**

Create `services/ingestor/ingestor/schemas.py`:

```python
from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


def _validate_tz_aware_utc(value: Any) -> datetime:
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value)
    elif isinstance(value, datetime):
        parsed = value
    else:
        raise TypeError("timestamp must be a datetime or ISO-8601 string")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    return parsed.astimezone(UTC)


def _validate_str_dict(value: Any) -> dict[str, str]:
    if not isinstance(value, dict):
        raise TypeError("mapping must be a JSON object of string keys and values")
    for k, v in value.items():
        if not isinstance(k, str) or not isinstance(v, str):
            raise TypeError("mapping keys and values must be strings")
    return value


class AlertmanagerAlert(BaseModel):
    """Single alert instance inside a Prometheus Alertmanager v4 webhook payload."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    status: Literal["firing", "resolved"]
    labels: dict[str, str]
    annotations: dict[str, str] = Field(default_factory=dict)
    startsAt: datetime
    endsAt: datetime | None = None
    generatorURL: str | None = None
    fingerprint: str | None = None

    @field_validator("labels", "annotations", mode="before")
    @classmethod
    def _validate_mappings(cls, value: Any) -> dict[str, str]:
        return _validate_str_dict(value)

    @field_validator("startsAt", mode="before")
    @classmethod
    def _validate_starts_at(cls, value: Any) -> datetime:
        return _validate_tz_aware_utc(value)

    @field_validator("endsAt", mode="before")
    @classmethod
    def _validate_ends_at(cls, value: Any) -> datetime | None:
        if value is None:
            return None
        return _validate_tz_aware_utc(value)


class AlertmanagerWebhookPayload(BaseModel):
    """Top-level Prometheus Alertmanager v4 webhook payload."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    alerts: list[AlertmanagerAlert]
    receiver: str | None = None
    status: Literal["firing", "resolved"] | None = None
    groupLabels: dict[str, str] = Field(default_factory=dict)
    commonLabels: dict[str, str] = Field(default_factory=dict)
    commonAnnotations: dict[str, str] = Field(default_factory=dict)
    groupKey: str | None = None
    version: str | None = None

    @field_validator("groupLabels", "commonLabels", "commonAnnotations", mode="before")
    @classmethod
    def _validate_top_level_mappings(cls, value: Any) -> dict[str, str]:
        return _validate_str_dict(value)

    @model_validator(mode="after")
    def _validate_alertnames(self) -> AlertmanagerWebhookPayload:
        for idx, alert in enumerate(self.alerts):
            merged = {**self.commonLabels, **alert.labels}
            alertname = merged.get("alertname", "").strip()
            if not alertname:
                raise ValueError(
                    f"alerts[{idx}].labels.alertname must be a non-empty string"
                )
        return self
```

Create `services/ingestor/ingestor/normalizer.py`:

```python
from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from uuid import NAMESPACE_URL, uuid5

from domain import Severity, SourceAlert, compute_fingerprint
from events import AlertReceived, format_utc_timestamp

from ingestor.schemas import AlertmanagerAlert

_SEVERITY_MAP: dict[str, Severity] = {
    "critical": Severity.SEV1,
    "sev1": Severity.SEV1,
    "p1": Severity.SEV1,
    "emergency": Severity.SEV1,
    "fatal": Severity.SEV1,
    "high": Severity.SEV2,
    "error": Severity.SEV2,
    "sev2": Severity.SEV2,
    "p2": Severity.SEV2,
    "warning": Severity.SEV3,
    "warn": Severity.SEV3,
    "medium": Severity.SEV3,
    "sev3": Severity.SEV3,
    "p3": Severity.SEV3,
    "info": Severity.SEV4,
    "informational": Severity.SEV4,
    "low": Severity.SEV4,
    "debug": Severity.SEV4,
    "sev4": Severity.SEV4,
    "p4": Severity.SEV4,
}

_SERVICE_LABEL_PRIORITY: tuple[str, ...] = (
    "deployment",
    "statefulset",
    "daemonset",
    "app",
    "app_kubernetes_io_name",
    "container",
    "service",
    "pod",
    "job",
)


def map_severity(raw: str | None) -> Severity:
    """Map an Alertmanager severity label to canonical mesh Severity (defaults to SEV3)."""
    if raw is None:
        return Severity.SEV3
    return _SEVERITY_MAP.get(raw.strip().lower(), Severity.SEV3)


def extract_namespace(
    alert_labels: Mapping[str, str],
    common_labels: Mapping[str, str],
    group_labels: Mapping[str, str],
) -> str:
    """Extract normalized namespace from alert, common, or group labels (defaults to 'default')."""
    for source in (alert_labels, common_labels, group_labels):
        candidate = source.get("namespace", "").strip()
        if candidate:
            return candidate
    return "default"


def extract_service(labels: Mapping[str, str]) -> str:
    """Extract affected workload name using workload-first label priority."""
    for key in _SERVICE_LABEL_PRIORITY:
        candidate = labels.get(key, "").strip()
        if candidate:
            return candidate
    return "unknown"


def normalize_alert(
    alert: AlertmanagerAlert,
    *,
    common_labels: Mapping[str, str],
    common_annotations: Mapping[str, str],
    group_labels: Mapping[str, str],
    group_key: str | None,
    received_at: datetime,
    service_name: str = "ingestor",
) -> tuple[AlertReceived, str]:
    """Normalize a firing AlertmanagerAlert into an AlertReceived event and idempotency key."""
    merged_labels = {**common_labels, **alert.labels}
    merged_annotations = {**common_annotations, **alert.annotations}

    alertname = merged_labels["alertname"].strip()
    namespace = extract_namespace(alert.labels, common_labels, group_labels)
    service = extract_service(merged_labels)
    severity = map_severity(merged_labels.get("severity"))
    fired_at_utc = alert.startsAt.astimezone(UTC)

    source_alert = SourceAlert(
        alertname=alertname,
        namespace=namespace,
        service=service,
        fired_at=fired_at_utc,
        labels=merged_labels,
        annotations=merged_annotations,
    )
    fingerprint = compute_fingerprint(source_alert)
    fired_at_iso = format_utc_timestamp(fired_at_utc)
    idempotency_key = f"{fingerprint}:{fired_at_iso}"
    event_id = str(uuid5(NAMESPACE_URL, f"irm:alert-received:{idempotency_key}"))

    raw_am_fp = (alert.fingerprint or "").strip()
    raw_group_key = (group_key or "").strip()
    causation_source = raw_am_fp or raw_group_key or fingerprint
    causation_id = f"alertmanager:{causation_source}:{fired_at_iso}"

    event = AlertReceived(
        event_id=event_id,
        incident_id=f"unassigned:{fingerprint}",
        causation_id=causation_id,
        produced_by=service_name,
        occurred_at=received_at.astimezone(UTC),
        alertname=alertname,
        namespace=namespace,
        service=service,
        fingerprint=fingerprint,
        severity=severity,
        fired_at=fired_at_utc,
        labels=merged_labels,
        annotations=merged_annotations,
    )
    return event, idempotency_key
```

- [ ] **Step 5: Run `services/ingestor` checks**

Run:
```bash
cd services/ingestor && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest tests/test_normalizer.py -v
```
Expected: All PASS.

- [ ] **Step 6: Commit Task 2**

```bash
git add uv.lock services/ingestor/
git commit -m "feat(ingestor): scaffold package, Alertmanager v4 schemas, and pure alert normalizer"
```

---

### Task 3: Bearer Auth, Prometheus Metrics & FastAPI App (`services/ingestor`)

**Files:**
- Create: `services/ingestor/ingestor/auth.py`
- Create: `services/ingestor/ingestor/metrics.py`
- Create: `services/ingestor/ingestor/app.py`
- Create: `services/ingestor/ingestor/main.py`
- Test: `services/ingestor/tests/test_webhook_api.py`

**Interfaces:**
- Consumes: `ingestor.schemas.AlertmanagerWebhookPayload`, `ingestor.normalizer.normalize_alert`, `adapters.registry.AdapterRegistry`, `config.settings.AppSettings`, `config.settings.PostgresSettings`, `events.wrap`, `events.topic_for_event`
- Produces:
  - `ingestor.auth.verify_bearer_token(authorization: str | None, expected_token: str) -> bool`
  - `ingestor.metrics.IngestorMetrics(registry: CollectorRegistry | None = None)`
  - `ingestor.app.load_ingestor_settings() -> AppSettings`
  - `ingestor.app.create_app(settings: AppSettings | None = None, *, registry: AdapterRegistry | None = None, metrics_registry: CollectorRegistry | None = None) -> FastAPI`
  - `ingestor.main.main() -> None`

- [ ] **Step 1: Write failing API unit tests in `services/ingestor/tests/test_webhook_api.py`**

Create `services/ingestor/tests/test_webhook_api.py`:

```python
from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from adapters.registry import AdapterRegistry
from config.settings import AppSettings, IngestorSettings, PostgresSettings
from events import TOPIC_ALERTS_V1, unwrap
from fastapi.testclient import TestClient
from ports_testing.fakes import InMemoryQueue
from prometheus_client import CollectorRegistry

from ingestor.app import create_app

FIXTURE_PATH = (
    Path(__file__).resolve().parents[2]
    / "scenario-runner"
    / "tests"
    / "fixtures"
    / "alerts"
    / "KubeDeploymentReplicasMismatch.json"
)
TEST_TOKEN = "test-webhook-token-123"


def _make_settings(token_env_key: str | None = "INGESTOR_WEBHOOK_TOKEN") -> AppSettings:
    ingestor_cfg = (
        IngestorSettings(webhook_token=token_env_key)  # type: ignore[arg-type]
        if token_env_key is not None
        else IngestorSettings(webhook_token=None)
    )
    return AppSettings(
        service_name="ingestor",
        queue={"backend": "memory", "dedup_window_seconds": 300.0},  # type: ignore[arg-type]
        locks={"backend": "memory"},  # type: ignore[arg-type]
        postgres=PostgresSettings(dsn=None),
        ingestor=ingestor_cfg,
    )


@pytest.fixture
def client_and_state(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[tuple[TestClient, AdapterRegistry, CollectorRegistry]]:
    monkeypatch.setenv("INGESTOR_WEBHOOK_TOKEN", TEST_TOKEN)
    settings = _make_settings()
    adapter_registry = AdapterRegistry(settings)
    metrics_registry = CollectorRegistry()
    app = create_app(
        settings,
        registry=adapter_registry,
        metrics_registry=metrics_registry,
    )
    with TestClient(app) as client:
        yield client, adapter_registry, metrics_registry


def test_auth_rejects_missing_and_invalid_tokens(
    client_and_state: tuple[TestClient, AdapterRegistry, CollectorRegistry],
) -> None:
    client, adapter_registry, metrics_registry = client_and_state
    fixture_body = FIXTURE_PATH.read_text(encoding="utf-8")

    for headers in (
        {},
        {"Authorization": "Basic dXNlcjpwYXNz"},
        {"Authorization": "Bearer "},
        {"Authorization": "Bearer wrong-token"},
    ):
        resp = client.post(
            "/webhook/alertmanager",
            content=fixture_body,
            headers={"Content-Type": "application/json", **headers},
        )
        assert resp.status_code == 401
        assert resp.headers.get("www-authenticate") == "Bearer"
        body = resp.json()
        assert body["error"]["code"] == "unauthorized"

    queue = adapter_registry.get_queue()
    assert isinstance(queue, InMemoryQueue)
    assert queue._published_history.get(TOPIC_ALERTS_V1, []) == []
    assert (
        metrics_registry.get_sample_value(
            "ingestor_webhook_errors_total", {"reason": "unauthorized"}
        )
        == 4.0
    )


@pytest.mark.parametrize(
    ("raw_body", "expected_reason"),
    [
        ("{not-json", "malformed_json"),
        ("[]", "validation_error"),
        ("{}", "validation_error"),
        ('{"alerts": "not-a-list"}', "validation_error"),
        (
            json.dumps(
                {
                    "alerts": [
                        {
                            "status": "firing",
                            "labels": {"namespace": "victim"},
                            "startsAt": "2026-09-02T04:04:19Z",
                        }
                    ]
                }
            ),
            "validation_error",
        ),
        (
            json.dumps(
                {
                    "alerts": [
                        {
                            "status": "firing",
                            "labels": {"alertname": "ValidAlert", "namespace": "victim"},
                            "startsAt": "2026-09-02T04:04:19Z",
                        },
                        {
                            "status": "firing",
                            "labels": {"alertname": "BadTsAlert"},
                            "startsAt": "not-a-date",
                        },
                    ]
                }
            ),
            "validation_error",
        ),
    ],
)
def test_malformed_payload_returns_400_publishes_nothing_and_increments_metric(
    client_and_state: tuple[TestClient, AdapterRegistry, CollectorRegistry],
    raw_body: str,
    expected_reason: str,
) -> None:
    client, adapter_registry, metrics_registry = client_and_state
    resp = client.post(
        "/webhook/alertmanager",
        content=raw_body,
        headers={
            "Authorization": f"Bearer {TEST_TOKEN}",
            "Content-Type": "application/json",
        },
    )
    assert resp.status_code == 400
    body = resp.json()
    assert body["error"]["code"] == "invalid_payload"
    assert isinstance(body["error"]["details"], list)
    assert len(body["error"]["details"]) >= 1

    queue = adapter_registry.get_queue()
    assert isinstance(queue, InMemoryQueue)
    assert queue._published_history.get(TOPIC_ALERTS_V1, []) == []
    assert (
        metrics_registry.get_sample_value(
            "ingestor_webhook_errors_total", {"reason": expected_reason}
        )
        == 1.0
    )


def test_valid_fixture_publishes_events_and_forwards_trace_context(
    client_and_state: tuple[TestClient, AdapterRegistry, CollectorRegistry],
) -> None:
    client, adapter_registry, metrics_registry = client_and_state
    fixture_body = FIXTURE_PATH.read_text(encoding="utf-8")
    traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

    resp = client.post(
        "/webhook/alertmanager",
        content=fixture_body,
        headers={
            "Authorization": f"Bearer {TEST_TOKEN}",
            "Content-Type": "application/json",
            "traceparent": traceparent,
        },
    )
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "accepted": 2, "ignored": 0}

    queue = adapter_registry.get_queue()
    assert isinstance(queue, InMemoryQueue)
    messages = queue._published_history[TOPIC_ALERTS_V1]
    assert len(messages) == 2

    ev1 = unwrap(messages[0])
    ev2 = unwrap(messages[1])
    assert ev1.event_type == "AlertReceived"
    assert ev2.event_type == "AlertReceived"
    assert messages[0].trace_context == {"traceparent": traceparent}
    assert (
        metrics_registry.get_sample_value(
            "ingestor_alerts_processed_total", {"outcome": "published"}
        )
        == 2.0
    )

    # Duplicate POST deduplicates cleanly
    resp2 = client.post(
        "/webhook/alertmanager",
        content=fixture_body,
        headers={
            "Authorization": f"Bearer {TEST_TOKEN}",
            "Content-Type": "application/json",
        },
    )
    assert resp2.status_code == 200
    assert len(queue._published_history[TOPIC_ALERTS_V1]) == 2


def test_resolved_alerts_acknowledged_and_not_published(
    client_and_state: tuple[TestClient, AdapterRegistry, CollectorRegistry],
) -> None:
    client, adapter_registry, metrics_registry = client_and_state
    payload = {
        "status": "resolved",
        "alerts": [
            {
                "status": "resolved",
                "labels": {
                    "alertname": "KubeDeploymentReplicasMismatch",
                    "namespace": "victim",
                    "deployment": "frontend-proxy",
                    "severity": "warning",
                },
                "startsAt": "2026-09-02T04:04:19.608Z",
                "endsAt": "2026-09-02T04:10:00.000Z",
            }
        ],
    }
    resp = client.post(
        "/webhook/alertmanager",
        json=payload,
        headers={"Authorization": f"Bearer {TEST_TOKEN}"},
    )
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "accepted": 0, "ignored": 1}

    queue = adapter_registry.get_queue()
    assert isinstance(queue, InMemoryQueue)
    assert queue._published_history.get(TOPIC_ALERTS_V1, []) == []
    assert (
        metrics_registry.get_sample_value(
            "ingestor_alerts_processed_total", {"outcome": "ignored_resolved"}
        )
        == 1.0
    )


def test_health_ready_metrics_and_publish_error(
    client_and_state: tuple[TestClient, AdapterRegistry, CollectorRegistry],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, adapter_registry, metrics_registry = client_and_state

    assert client.get("/healthz").status_code == 200
    assert client.get("/readyz").status_code == 200

    metrics_resp = client.get("/metrics")
    assert metrics_resp.status_code == 200
    assert "ingestor_webhooks_total" in metrics_resp.text

    monkeypatch.setattr(
        adapter_registry, "check_redis_health", AsyncMock(return_value=False)
    )
    assert client.get("/readyz").status_code == 503

    queue = adapter_registry.get_queue()
    monkeypatch.setattr(
        queue, "publish", AsyncMock(side_effect=RuntimeError("redis down"))
    )
    resp = client.post(
        "/webhook/alertmanager",
        content=FIXTURE_PATH.read_text(encoding="utf-8"),
        headers={
            "Authorization": f"Bearer {TEST_TOKEN}",
            "Content-Type": "application/json",
        },
    )
    assert resp.status_code == 503
    assert (
        metrics_registry.get_sample_value(
            "ingestor_webhook_errors_total", {"reason": "publish_error"}
        )
        == 1.0
    )


def test_startup_fails_closed_when_token_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("INGESTOR_WEBHOOK_TOKEN", raising=False)
    app_no_ref = create_app(_make_settings(token_env_key=None))
    with pytest.raises(RuntimeError, match="webhook_token"):
        with TestClient(app_no_ref):
            pass

    monkeypatch.setenv("INGESTOR_WEBHOOK_TOKEN", "   ")
    app_blank = create_app(_make_settings(token_env_key="INGESTOR_WEBHOOK_TOKEN"))
    with pytest.raises(RuntimeError, match="empty"):
        with TestClient(app_blank):
            pass
```

- [ ] **Step 2: Run tests to verify failure**

Run: `cd services/ingestor && uv run pytest tests/test_webhook_api.py -v`  
Expected: FAIL (`ModuleNotFoundError: No module named 'ingestor.app'`).

- [ ] **Step 3: Implement `auth.py`, `metrics.py`, `app.py`, `main.py`**

Create `services/ingestor/ingestor/auth.py`:

```python
from __future__ import annotations

import hmac


def verify_bearer_token(authorization: str | None, expected_token: str) -> bool:
    """Validate an HTTP Authorization header containing a Bearer token in constant time."""
    if not authorization or not expected_token:
        return False
    parts = authorization.split(" ", 1)
    if len(parts) != 2:
        return False
    scheme, presented = parts
    if scheme.lower() != "bearer" or not presented:
        return False
    return hmac.compare_digest(presented, expected_token)
```

Create `services/ingestor/ingestor/metrics.py`:

```python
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
        self.registry: CollectorRegistry = (
            REGISTRY if registry is None else registry
        )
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
```

Create `services/ingestor/ingestor/app.py`:

```python
from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

from adapters.registry import AdapterRegistry
from config.settings import AppSettings, PostgresSettings
from events import topic_for_event, wrap
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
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
        to_publish = []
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
        except Exception as exc:  # noqa: BLE001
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
```

Create `services/ingestor/ingestor/main.py`:

```python
from __future__ import annotations

import logging
import os

import uvicorn

from ingestor.app import create_app


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    host = os.environ.get("INGESTOR_HOST", "0.0.0.0")
    port = int(os.environ.get("INGESTOR_PORT", "8080"))
    uvicorn.run(create_app(), host=host, port=port)


if __name__ == "__main__":
    main()
```

- [ ] **Step 4: Run `services/ingestor` lint, typecheck & unit tests**

Run:
```bash
cd services/ingestor && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest tests/test_normalizer.py tests/test_webhook_api.py --cov=. --cov-fail-under=80 -v
```
Expected: All PASS.

- [ ] **Step 5: Commit Task 3**

```bash
git add services/ingestor/ingestor/ services/ingestor/tests/test_webhook_api.py
git commit -m "feat(ingestor): add FastAPI webhook app, bearer auth, Prometheus metrics, and probes"
```

---

### Task 4: Real Redis Integration Tests with 0.3 Fixtures

**Files:**
- Create: `services/ingestor/tests/test_redis_integration.py`

**Interfaces:**
- Consumes: `ingestor.app.create_app`, `adapters.registry.AdapterRegistry`, `events.TOPIC_ALERTS_V1`, `events.AlertReceived`, `events.unwrap`, all `*.json` files under `services/scenario-runner/tests/fixtures/alerts/`

- [ ] **Step 1: Write real Redis integration tests in `services/ingestor/tests/test_redis_integration.py`**

Create `services/ingestor/tests/test_redis_integration.py`:

```python
from __future__ import annotations

import asyncio
import json
import os
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from adapters.registry import AdapterRegistry
from config.settings import AppSettings, IngestorSettings, PostgresSettings
from domain import Severity
from events import TOPIC_ALERTS_V1, AlertReceived, unwrap
from prometheus_client import CollectorRegistry
from redis.asyncio import Redis

from ingestor.app import create_app

FIXTURES_DIR = (
    Path(__file__).resolve().parents[2]
    / "scenario-runner"
    / "tests"
    / "fixtures"
    / "alerts"
)
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
TEST_TOKEN = "redis-integration-token-456"


@pytest_asyncio.fixture
async def redis_client() -> AsyncIterator[Redis]:
    client = Redis.from_url(REDIS_URL)
    await client.flushdb()
    try:
        yield client
    finally:
        await client.flushdb()
        await client.aclose()


@pytest_asyncio.fixture
async def live_ingestor(
    monkeypatch: pytest.MonkeyPatch,
    redis_client: Redis,
) -> AsyncIterator[tuple[httpx.AsyncClient, AdapterRegistry, Redis]]:
    monkeypatch.setenv("INGESTOR_WEBHOOK_TOKEN", TEST_TOKEN)
    settings = AppSettings(
        service_name="ingestor",
        queue={
            "backend": "redis",
            "redis_url": REDIS_URL,
            "dedup_window_seconds": 300.0,
        },  # type: ignore[arg-type]
        locks={"backend": "redis", "redis_url": REDIS_URL},  # type: ignore[arg-type]
        postgres=PostgresSettings(dsn=None),
        ingestor=IngestorSettings(webhook_token="INGESTOR_WEBHOOK_TOKEN"),  # type: ignore[arg-type]
    )
    adapter_registry = AdapterRegistry(settings)
    app = create_app(
        settings,
        registry=adapter_registry,
        metrics_registry=CollectorRegistry(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            yield client, adapter_registry, redis_client


@pytest.mark.asyncio
async def test_all_03_fixtures_publish_alert_received_on_real_redis(
    live_ingestor: tuple[httpx.AsyncClient, AdapterRegistry, Redis],
) -> None:
    client, adapter_registry, redis_client = live_ingestor
    fixture_files = sorted(FIXTURES_DIR.glob("*.json"))
    assert len(fixture_files) >= 1

    # Readiness check against live Redis
    ready = await client.get("/readyz")
    assert ready.status_code == 200
    assert ready.json() == {"status": "ready"}

    expected_firing = 0
    for fixture_path in fixture_files:
        raw_text = fixture_path.read_text(encoding="utf-8")
        raw_payload = json.loads(raw_text)
        firing_in_file = sum(
            1 for a in raw_payload["alerts"] if a.get("status") == "firing"
        )
        expected_firing += firing_in_file

        resp = await client.post(
            "/webhook/alertmanager",
            content=raw_text,
            headers={
                "Authorization": f"Bearer {TEST_TOKEN}",
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 200
        assert resp.json()["accepted"] == firing_in_file

    # 1. Inspect raw Redis stream entries directly
    entries = await redis_client.xrange(TOPIC_ALERTS_V1, min="-", max="+")
    assert len(entries) == expected_firing

    # 2. Consume through RedisStreamQueue and unwrap via libs/events
    queue = adapter_registry.get_queue()
    consumed: list[AlertReceived] = []

    async def _drain() -> None:
        async for msg in queue.consume(TOPIC_ALERTS_V1, group="test-ingestor-e2e"):
            event = unwrap(msg)
            assert isinstance(event, AlertReceived)
            consumed.append(event)
            await queue.ack(msg)
            if len(consumed) >= expected_firing:
                break

    await asyncio.wait_for(_drain(), timeout=5.0)
    assert len(consumed) == expected_firing

    by_alertname = {ev.alertname: ev for ev in consumed}
    assert by_alertname["KubeDeploymentReplicasMismatch"].service == "frontend-proxy"
    assert by_alertname["KubeDeploymentReplicasMismatch"].severity == Severity.SEV3
    assert by_alertname["KubePodCrashLooping"].service == "fraud-detection"
    assert by_alertname["KubePodCrashLooping"].severity == Severity.SEV1


@pytest.mark.asyncio
async def test_duplicate_webhook_delivery_publishes_once_on_real_redis(
    live_ingestor: tuple[httpx.AsyncClient, AdapterRegistry, Redis],
) -> None:
    client, _adapter_registry, redis_client = live_ingestor
    fixture_path = FIXTURES_DIR / "KubeDeploymentReplicasMismatch.json"
    raw_text = fixture_path.read_text(encoding="utf-8")
    headers = {
        "Authorization": f"Bearer {TEST_TOKEN}",
        "Content-Type": "application/json",
    }

    # First delivery
    resp1 = await client.post("/webhook/alertmanager", content=raw_text, headers=headers)
    assert resp1.status_code == 200
    assert resp1.json()["accepted"] == 2

    # Identical second delivery
    resp2 = await client.post("/webhook/alertmanager", content=raw_text, headers=headers)
    assert resp2.status_code == 200

    # Delivery with different groupKey but identical alert fingerprint + startsAt
    modified = json.loads(raw_text)
    modified["groupKey"] = "{}:{namespace=\"victim\",retry=\"2\"}"
    resp3 = await client.post("/webhook/alertmanager", json=modified, headers=headers)
    assert resp3.status_code == 200

    entries = await redis_client.xrange(TOPIC_ALERTS_V1, min="-", max="+")
    assert len(entries) == 2

    # Same alert with a new startsAt IS a new firing instance and publishes 1 more event
    new_instance = json.loads(raw_text)
    new_instance["alerts"] = [new_instance["alerts"][0]]
    new_instance["alerts"][0]["startsAt"] = "2026-09-02T05:00:00.000Z"
    resp4 = await client.post(
        "/webhook/alertmanager", json=new_instance, headers=headers
    )
    assert resp4.status_code == 200

    entries_after = await redis_client.xrange(TOPIC_ALERTS_V1, min="-", max="+")
    assert len(entries_after) == 3
```

- [ ] **Step 2: Run full `services/ingestor` test suite against live Docker Compose Redis**

Run:
```bash
make deps-up && cd services/ingestor && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80 -v
```
Expected: All PASS (including real Redis 0.3 fixture & idempotency tests!).

- [ ] **Step 3: Commit Task 4**

```bash
git add services/ingestor/tests/test_redis_integration.py
git commit -m "test(ingestor): add real Redis integration tests for 0.3 fixtures and webhook idempotency"
```

---

### Task 5: Container Image, Trivy-Hardened Helm Chart, Alertmanager Rewiring & Docs

**Files:**
- Create: `services/ingestor/Dockerfile`
- Modify: `services/ingestor/README.md`
- Create: `infra/ingestor/Chart.yaml`
- Create: `infra/ingestor/values.yaml`
- Create: `infra/ingestor/values-local.yaml`
- Create: `infra/ingestor/templates/_helpers.tpl`
- Create: `infra/ingestor/templates/deployment.yaml`
- Create: `infra/ingestor/templates/service.yaml`
- Modify: `infra/monitoring/values-local.yaml:29-51`

**Interfaces:**
- Service DNS inside cluster: `http://ingestor.mesh-system.svc.cluster.local:8080/webhook/alertmanager`
- Shared K8s Secret name/key in both `mesh-system` and `monitoring`: Secret `ingestor-webhook-token`, key `token`

- [ ] **Step 1: Create `services/ingestor/Dockerfile`**

Create `services/ingestor/Dockerfile`:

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
COPY services/ingestor ./services/ingestor

RUN pip install --no-cache-dir uv \
    && uv sync --frozen --no-dev --package ingestor \
    && chown -R 10001:10001 /app

USER 10001:10001
EXPOSE 8080

ENTRYPOINT ["/app/.venv/bin/python", "-m", "ingestor.main"]
```

- [ ] **Step 2: Create Trivy-hardened Helm chart under `infra/ingestor/`**

Create `infra/ingestor/Chart.yaml`:
```yaml
apiVersion: v2
name: mesh-ingestor
description: Alertmanager webhook ingestor service for Incident Response Mesh
type: application
version: 0.1.0
appVersion: "0.1.0"
```

Create `infra/ingestor/values.yaml`:
```yaml
replicaCount: 1

image:
  repository: irm-registry:5000/ingestor
  tag: local
  pullPolicy: Always

service:
  port: 8080

config:
  appEnv: cluster
  redisUrl: redis://redis.mesh-system.svc.cluster.local:6379/0
  dedupWindowSeconds: "3600"
  logLevel: INFO

webhookToken:
  existingSecret: ingestor-webhook-token
  secretKey: token

resources:
  requests:
    cpu: 50m
    memory: 128Mi
  limits:
    cpu: 250m
    memory: 256Mi
```

Create `infra/ingestor/values-local.yaml`:
```yaml
# Local k3d / AWS Spot k3d sandbox overrides
replicaCount: 1

image:
  repository: irm-registry:5000/ingestor
  tag: local
  pullPolicy: Always

resources:
  requests:
    cpu: 50m
    memory: 128Mi
  limits:
    cpu: 250m
    memory: 256Mi
```

Create `infra/ingestor/templates/_helpers.tpl`:
```gotemplate
{{- define "mesh-ingestor.labels" -}}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/part-of: incident-response-mesh
{{- end -}}
```

Create `infra/ingestor/templates/deployment.yaml`:
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ingestor
  namespace: {{ .Release.Namespace }}
  labels:
    app.kubernetes.io/name: ingestor
    {{- include "mesh-ingestor.labels" . | nindent 4 }}
spec:
  replicas: {{ .Values.replicaCount }}
  selector:
    matchLabels:
      app.kubernetes.io/name: ingestor
  template:
    metadata:
      labels:
        app.kubernetes.io/name: ingestor
        {{- include "mesh-ingestor.labels" . | nindent 8 }}
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: {{ .Values.service.port | quote }}
        prometheus.io/path: "/metrics"
    spec:
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: ingestor
          image: "{{ .Values.image.repository }}:{{ .Values.image.tag }}"
          imagePullPolicy: {{ .Values.image.pullPolicy }}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop:
                - ALL
          ports:
            - name: http
              containerPort: 8080
              protocol: TCP
          env:
            - name: APP_ENV
              value: {{ .Values.config.appEnv | quote }}
            - name: QUEUE__REDIS_URL
              value: {{ .Values.config.redisUrl | quote }}
            - name: QUEUE__DEDUP_WINDOW_SECONDS
              value: {{ .Values.config.dedupWindowSeconds | quote }}
            - name: LOG_LEVEL
              value: {{ .Values.config.logLevel | quote }}
            - name: INGESTOR__WEBHOOK_TOKEN
              value: INGESTOR_WEBHOOK_TOKEN
            - name: INGESTOR_WEBHOOK_TOKEN
              valueFrom:
                secretKeyRef:
                  name: {{ .Values.webhookToken.existingSecret | quote }}
                  key: {{ .Values.webhookToken.secretKey | quote }}
          volumeMounts:
            - name: tmp
              mountPath: /tmp
          livenessProbe:
            httpGet:
              path: /healthz
              port: http
            initialDelaySeconds: 5
            periodSeconds: 10
            timeoutSeconds: 3
          readinessProbe:
            httpGet:
              path: /readyz
              port: http
            initialDelaySeconds: 5
            periodSeconds: 5
            timeoutSeconds: 3
          resources:
            {{- toYaml .Values.resources | nindent 12 }}
      volumes:
        - name: tmp
          emptyDir: {}
```

Create `infra/ingestor/templates/service.yaml`:
```yaml
apiVersion: v1
kind: Service
metadata:
  name: ingestor
  namespace: {{ .Release.Namespace }}
  labels:
    app.kubernetes.io/name: ingestor
    {{- include "mesh-ingestor.labels" . | nindent 4 }}
spec:
  type: ClusterIP
  selector:
    app.kubernetes.io/name: ingestor
  ports:
    - name: http
      port: {{ .Values.service.port }}
      targetPort: http
      protocol: TCP
```

- [ ] **Step 3: Update Alertmanager receiver in `infra/monitoring/values-local.yaml`**

Update the `alertmanager:` block in `infra/monitoring/values-local.yaml`:

```yaml
alertmanager:
  alertmanagerSpec:
    secrets:
      - ingestor-webhook-token
  config:
    global:
      resolve_timeout: 1m
    route:
      group_by: ['namespace']
      group_wait: 10s
      group_interval: 10s
      repeat_interval: 1h
      receiver: 'mesh-ingestor'
    receivers:
    - name: 'null'
    - name: 'mesh-ingestor'
      webhook_configs:
      - url: 'http://ingestor.mesh-system.svc.cluster.local:8080/webhook/alertmanager'
        send_resolved: true
        http_config:
          authorization:
            type: Bearer
            credentials_file: /etc/alertmanager/secrets/ingestor-webhook-token/token
    - name: 'echo-webhook'
      webhook_configs:
      - url: 'http://alert-echo.monitoring.svc.cluster.local:8080/'
```

- [ ] **Step 4: Write `services/ingestor/README.md` with stream-tail CLI commands**

Create `services/ingestor/README.md` documenting endpoints (`/webhook/alertmanager`, `/healthz`, `/readyz`, `/metrics`), required environment variables, local execution, Helm deployment, and exact CLI commands to inspect/tail the bus:

```markdown
# Alertmanager Ingestor (`services/ingestor`)

Front-door FastAPI service for the Incident Response Mesh. Receives Prometheus Alertmanager v4 webhooks, verifies the Bearer token, validates and normalizes firing alerts into canonical `AlertReceived` wire events (`libs/events`), and publishes them idempotently to Redis stream `mesh.alerts.v1`.

## Endpoints

| Method & Path | Auth | Description |
| :--- | :--- | :--- |
| `POST /webhook/alertmanager` | `Authorization: Bearer <token>` | Accepts Alertmanager v4 grouped webhook payloads; publishes one `AlertReceived` per firing alert (ignores `resolved` with `200`). Returns `401` on auth failure and `400` with structured JSON error on malformed payloads. |
| `GET /healthz` | None | Liveness probe (`200 {"status": "ok"}`). |
| `GET /readyz` | None | Readiness probe — pings Redis when `queue.backend == "redis"` (`200` / `503`). |
| `GET /metrics` | None | Prometheus counters (`ingestor_webhooks_total`, `ingestor_alerts_processed_total`, `ingestor_webhook_errors_total`). |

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
```

- [ ] **Step 5: Verify Helm lint, Docker build, Trivy image scan, and `security-audit.py`**

Run:
```bash
helm lint infra/ingestor -f infra/ingestor/values-local.yaml
helm template mesh-ingestor infra/ingestor -n mesh-system -f infra/ingestor/values-local.yaml >/dev/null
docker build -t ingestor:test -f services/ingestor/Dockerfile .
trivy image ingestor:test --exit-code 1 --severity HIGH,CRITICAL
uv run scripts/security-audit.py
```
Expected: All PASS with exit code 0!

- [ ] **Step 6: Commit Task 5**

```bash
git add services/ingestor/Dockerfile services/ingestor/README.md infra/ingestor/ infra/monitoring/values-local.yaml
git commit -m "feat(ingestor,infra): add hardened Dockerfile, Helm chart, Alertmanager rewiring, and bus-tail docs"
```

---

### Task 6: CI Pipeline, Makefile & Low-Cost AWS Spot Sandbox Scripts

**Files:**
- Modify: `.github/workflows/ci.yml`
- Modify: `Makefile`
- Modify: `services/scenario-runner/scripts/aws-deploy.sh`
- Modify: `services/scenario-runner/scripts/aws-teardown.sh`

- [ ] **Step 1: Update `.github/workflows/ci.yml`**

1. In `detect-changes` `filters`, add `services_ingestor`:
   ```yaml
            services_ingestor:
              - 'services/ingestor/**'
              - 'libs/adapters/**'
              - 'libs/config/**'
              - 'libs/domain/**'
              - 'libs/events/**'
              - 'libs/ports/**'
              - 'services/scenario-runner/tests/fixtures/alerts/**'
              - 'docker-compose.yml'
              - 'pyproject.toml'
              - 'uv.lock'
   ```
2. In `test` job, update Compose start & teardown conditions to include `matrix.package == 'services_ingestor'`:
   ```yaml
      - name: Start stateful dependencies (Compose)
        if: matrix.package == 'libs_adapters' || matrix.package == 'libs_db' || matrix.package == 'services_ingestor'
        run: docker compose up -d --wait
   ```
   and:
   ```yaml
      - name: Teardown stateful dependencies (Compose)
        if: always() && (matrix.package == 'libs_adapters' || matrix.package == 'libs_db' || matrix.package == 'services_ingestor')
        run: docker compose down -v
   ```
3. In `docker-build` job, trigger whenever `services_hello_world` OR `services_ingestor` changes and build + Trivy-scan each changed service image:
   ```yaml
  docker-build:
    needs: detect-changes
    if: contains(needs.detect-changes.outputs.packages, 'services_hello_world') || contains(needs.detect-changes.outputs.packages, 'services_ingestor')
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Install Trivy
        uses: aquasecurity/setup-trivy@v0.3.1
      - name: Build and Scan hello-world
        if: contains(needs.detect-changes.outputs.packages, 'services_hello_world')
        run: |
          docker build -t hello-world:test -f services/hello-world/Dockerfile .
          trivy image hello-world:test --exit-code 1 --severity HIGH,CRITICAL
      - name: Build and Scan ingestor
        if: contains(needs.detect-changes.outputs.packages, 'services_ingestor')
        run: |
          docker build -t ingestor:test -f services/ingestor/Dockerfile .
          trivy image ingestor:test --exit-code 1 --severity HIGH,CRITICAL
   ```

- [ ] **Step 2: Update `Makefile`**

Add `ingestor-secret`, `ingestor-build`, `ingestor-up`, `ingestor-down`, `bus-tail`, `aws-up`, `aws-down`, and call `ingestor-secret` inside `monitoring-up`:

```makefile
.PHONY: ingestor-secret
ingestor-secret: check-prereqs
	@TOKEN="$${INGESTOR_WEBHOOK_TOKEN:-$$(openssl rand -hex 24 2>/dev/null || echo irm-local-webhook-bearer)}"; \
	if kubectl get secret ingestor-webhook-token -n mesh-system >/dev/null 2>&1 && [ -z "$${INGESTOR_WEBHOOK_TOKEN:-}" ]; then \
		TOKEN="$$(kubectl get secret ingestor-webhook-token -n mesh-system -o jsonpath='{.data.token}' | base64 -d)"; \
	fi; \
	kubectl create namespace mesh-system --dry-run=client -o yaml | kubectl apply -f -; \
	kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -; \
	kubectl create secret generic ingestor-webhook-token --from-literal=token="$$TOKEN" -n mesh-system --dry-run=client -o yaml | kubectl apply -f -; \
	kubectl create secret generic ingestor-webhook-token --from-literal=token="$$TOKEN" -n monitoring --dry-run=client -o yaml | kubectl apply -f -

.PHONY: ingestor-build
ingestor-build: check-prereqs
	docker build -t localhost:5001/ingestor:local -f services/ingestor/Dockerfile .
	docker push localhost:5001/ingestor:local

.PHONY: ingestor-up
ingestor-up: ingestor-secret ingestor-build
	helm upgrade --install mesh-ingestor infra/ingestor \
		--namespace mesh-system --create-namespace \
		-f infra/ingestor/values-local.yaml
	@echo "Waiting for ingestor rollout in mesh-system..."
	kubectl rollout status deployment/ingestor -n mesh-system --timeout=3m

.PHONY: ingestor-down
ingestor-down: check-prereqs
	helm uninstall mesh-ingestor -n mesh-system || true

.PHONY: bus-tail
bus-tail: check-prereqs
	kubectl exec -n mesh-system redis-0 -- redis-cli XREAD BLOCK 0 STREAMS mesh.alerts.v1 0-0

.PHONY: aws-up
aws-up:
	./services/scenario-runner/scripts/aws-deploy.sh

.PHONY: aws-down
aws-down:
	./services/scenario-runner/scripts/aws-teardown.sh
```

And add `ingestor-secret` as prerequisite on `monitoring-up`:
```makefile
monitoring-up: check-prereqs ingestor-secret
```

- [ ] **Step 3: Update `services/scenario-runner/scripts/aws-deploy.sh` and `aws-teardown.sh`**

Update `services/scenario-runner/scripts/aws-deploy.sh`:
- Default `INSTANCE_TYPE="${INSTANCE_TYPE:-t3a.xlarge}"` (lowest-cost 16 GB Spot instance, overridable via env var; fallback note if `t3a.xlarge` capacity unavailable: `INSTANCE_TYPE=t3.xlarge`).
- Dynamically fetch latest Ubuntu 22.04 LTS AMI via SSM:
  ```bash
  AMI_ID="${AMI_ID:-$(aws ssm get-parameter --name /aws/service/canonical/ubuntu/server/22.04/stable/current/amd64/hvm/ebs-gp2/ami-id --query 'Parameter.Value' --output text)}"
  ```
- Pass `--instance-initiated-shutdown-behavior terminate` to `aws ec2 run-instances` so the 3-hour dead-man switch (`shutdown -P +180`) terminates the Spot instance cleanly.
- Exclude local caches/venvs in `rsync`:
  ```bash
  rsync -avz \
    --exclude '.git' \
    --exclude '.gemini' \
    --exclude '.venv' \
    --exclude '**/__pycache__' \
    --exclude '.pytest_cache' \
    --exclude '.mypy_cache' \
    --exclude '.ruff_cache' \
    -e "ssh $SSH_OPTS" ./ ubuntu@$PUBLIC_IP:~/incident-response-mesh/
  ```
- Bootstrap the full mesh + victim + monitoring + chaos stack in order:
  ```bash
  ssh $SSH_OPTS ubuntu@$PUBLIC_IP "cd incident-response-mesh && sg docker -c 'make cluster-up backbone-up ingestor-up monitoring-up victim-up chaos-up'"
  ```

Update `services/scenario-runner/scripts/aws-teardown.sh`:
- Fix line 30: `rm -f "$HOME/.ssh/$KEY_NAME.pem" 2>/dev/null || true`

- [ ] **Step 4: Validate scripts, CI YAML, and full local test suites**

Run:
```bash
bash -n services/scenario-runner/scripts/aws-deploy.sh
bash -n services/scenario-runner/scripts/aws-teardown.sh
python3 -c "import yaml; yaml.safe_load(open('.github/workflows/ci.yml'))"
uv run scripts/security-audit.py
```
Expected: All PASS.

- [ ] **Step 5: Commit Task 6**

```bash
git add .github/workflows/ci.yml Makefile services/scenario-runner/scripts/aws-deploy.sh services/scenario-runner/scripts/aws-teardown.sh
git commit -m "chore(ci,infra): add ingestor CI matrix/Trivy build, Makefile targets, and AWS Spot sandbox updates"
```

---

### Task 7: Realtime AWS EC2 Spot End-to-End Verification (`make chaos RUN=pod-kill`) & Immediate Teardown

**Files:**
- No permanent code files required (captures live runtime evidence for PR description; if any real Helm/Alertmanager/AWS deployment friction surfaces, fix cleanly and commit).

- [ ] **Step 1: Provision low-cost AWS Spot sandbox & deploy full stack**

Run: `make aws-up` (if `t3a.xlarge` has Spot capacity shortage in a zone, retry with `INSTANCE_TYPE=t3.xlarge make aws-up`).  
Record the `PUBLIC_IP` and verify remotely via SSH:
```bash
ssh -i ~/.ssh/irm-sandbox-key.pem -o StrictHostKeyChecking=no ubuntu@$PUBLIC_IP \
  "kubectl get pods -n mesh-system && kubectl get pods -n monitoring && kubectl get pods -n chaos"
```
Expected: `postgres-0`, `redis-0`, `ingestor-*`, Alertmanager, Prometheus, Chaos Mesh, and `victim/frontend-proxy` all `Running` & `Ready`.

- [ ] **Step 2: Smoke-test `/healthz`, `/readyz`, `/metrics`, and `401` auth rejection in-cluster on AWS**

Run remotely via SSH:
```bash
ssh -i ~/.ssh/irm-sandbox-key.pem -o StrictHostKeyChecking=no ubuntu@$PUBLIC_IP \
  "kubectl run ingestor-smoke -n mesh-system --image=curlimages/curl:8.10.1 --restart=Never --rm -i -- sh -c '
    curl -sf http://ingestor.mesh-system.svc.cluster.local:8080/healthz && echo
    curl -sf http://ingestor.mesh-system.svc.cluster.local:8080/readyz && echo
    curl -s -o /dev/null -w \"unauth_status=%{http_code}\n\" -X POST http://ingestor.mesh-system.svc.cluster.local:8080/webhook/alertmanager -H \"Content-Type: application/json\" -d \"{}\"
  '"
```
Expected: `{"status":"ok"}`, `{"status":"ready"}`, `unauth_status=401`.

- [ ] **Step 3: Execute `make chaos RUN=pod-kill` on AWS and capture live `mesh.alerts.v1` Redis stream event**

Run remotely via SSH:
```bash
ssh -i ~/.ssh/irm-sandbox-key.pem -o StrictHostKeyChecking=no ubuntu@$PUBLIC_IP \
  "cd ~/incident-response-mesh && sg docker -c 'make chaos RUN=pod-kill'"
```
Wait for Prometheus alert evaluation (`for: 30s`) + Alertmanager `group_wait: 10s`, then capture live bus entries, ingestor logs, and `/metrics`:
```bash
ssh -i ~/.ssh/irm-sandbox-key.pem -o StrictHostKeyChecking=no ubuntu@$PUBLIC_IP \
  "kubectl exec -n mesh-system redis-0 -- redis-cli XRANGE mesh.alerts.v1 - + && \
   kubectl logs -n mesh-system -l app.kubernetes.io/name=ingestor --tail=40"
```
Expected: Live `AlertReceived` message(s) visible on `mesh.alerts.v1` with normalized `alertname`, `namespace="victim"`, `service`, `fingerprint`, `severity`, `incident_id="unassigned:<fp>"`, `causation_id`, `idempotency_key`, and `schema_version="1.0"`. Save this captured output verbatim for the PR description!

- [ ] **Step 4: Immediately tear down AWS Spot sandbox and verify zero lingering AWS resources**

Run:
```bash
make aws-down
aws ec2 describe-instances \
  --filters "Name=tag:Name,Values=irm-sandbox" "Name=instance-state-name,Values=pending,running,stopping,stopped" \
  --query 'Reservations[*].Instances[*].[InstanceId,State.Name]' --output text
```
Expected: Empty output (zero running or stopped `irm-sandbox` instances).

- [ ] **Step 5: Run final local verification across all touched packages & security gates**

Run:
```bash
make deps-up
(cd libs/config && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80)
(cd libs/adapters && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80)
(cd services/ingestor && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && uv run pytest --cov=. --cov-fail-under=80)
uv run scripts/security-audit.py
make deps-down
```
Expected: All PASS. Then push `feature/alertmanager-ingestor` and open the Pull Request against `main` with the captured AWS live chaos-to-bus demo recorded in the PR description (per `AGENTS.md`).
