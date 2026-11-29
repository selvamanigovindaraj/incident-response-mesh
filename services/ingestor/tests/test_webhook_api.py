from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from adapters.registry import AdapterRegistry
from config.secrets import SecretRef
from config.settings import (
    AppSettings,
    IngestorSettings,
    LocksSettings,
    PostgresSettings,
    QueueSettings,
)
from events import TOPIC_ALERTS_V1, unwrap
from fastapi.testclient import TestClient
from ports_testing.fakes import InMemoryQueue
from prometheus_client import CollectorRegistry

from ingestor.app import create_app, load_ingestor_settings
from ingestor.auth import verify_bearer_token
from ingestor.main import main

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
    ingestor_cfg = IngestorSettings.model_validate({"webhook_token": token_env_key})
    return AppSettings(
        service_name="ingestor",
        queue=QueueSettings(backend="memory", dedup_window_seconds=300.0),
        locks=LocksSettings(backend="memory"),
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


def test_verify_bearer_token_edge_cases() -> None:
    assert verify_bearer_token("Bearer secret", "secret") is True
    assert verify_bearer_token("bearer secret", "secret") is True
    assert verify_bearer_token("BEARER secret", "secret") is True
    assert verify_bearer_token(None, "secret") is False
    assert verify_bearer_token("", "secret") is False
    assert verify_bearer_token("Bearer secret", "") is False
    assert verify_bearer_token("JustAToken", "secret") is False
    assert verify_bearer_token("Basic secret", "secret") is False
    assert verify_bearer_token("Bearer ", "secret") is False
    assert verify_bearer_token("Bearer wrong", "secret") is False


def test_load_ingestor_settings_disables_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("APP_ENV", "cluster")
    settings = load_ingestor_settings()
    assert settings.service_name == "ingestor"
    assert settings.postgres.dsn is None
    assert settings.ingestor.webhook_token == SecretRef("INGESTOR_WEBHOOK_TOKEN")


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
    assert (
        metrics_registry.get_sample_value(
            "ingestor_webhooks_total", {"outcome": "unauthorized"}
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
                            "labels": {
                                "alertname": "ValidAlert",
                                "namespace": "victim",
                            },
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
        (
            json.dumps(
                {
                    "alerts": [
                        {
                            "status": "firing",
                            "labels": {"alertname": "NaiveTsAlert"},
                            "startsAt": "2026-09-02T04:04:19",
                        }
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
    assert (
        metrics_registry.get_sample_value(
            "ingestor_webhooks_total", {"outcome": "invalid_payload"}
        )
        == 1.0
    )


def test_valid_fixture_publishes_events_and_forwards_trace_context(
    client_and_state: tuple[TestClient, AdapterRegistry, CollectorRegistry],
) -> None:
    client, adapter_registry, metrics_registry = client_and_state
    fixture_body = FIXTURE_PATH.read_text(encoding="utf-8")
    traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    tracestate = "congo=t61rcWkgMzE"

    resp = client.post(
        "/webhook/alertmanager",
        content=fixture_body,
        headers={
            "Authorization": f"bearer {TEST_TOKEN}",
            "Content-Type": "application/json",
            "traceparent": traceparent,
            "tracestate": tracestate,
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
    assert messages[0].trace_context == {
        "traceparent": traceparent,
        "tracestate": tracestate,
    }
    assert (
        metrics_registry.get_sample_value(
            "ingestor_alerts_processed_total", {"outcome": "published"}
        )
        == 2.0
    )
    assert (
        metrics_registry.get_sample_value(
            "ingestor_webhooks_total", {"outcome": "accepted"}
        )
        == 1.0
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


def test_empty_alerts_list_acknowledged(
    client_and_state: tuple[TestClient, AdapterRegistry, CollectorRegistry],
) -> None:
    client, adapter_registry, metrics_registry = client_and_state
    resp = client.post(
        "/webhook/alertmanager",
        json={"alerts": []},
        headers={"Authorization": f"Bearer {TEST_TOKEN}"},
    )
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "accepted": 0, "ignored": 0}
    queue = adapter_registry.get_queue()
    assert isinstance(queue, InMemoryQueue)
    assert queue._published_history.get(TOPIC_ALERTS_V1, []) == []
    assert (
        metrics_registry.get_sample_value(
            "ingestor_webhooks_total", {"outcome": "accepted"}
        )
        == 1.0
    )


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

    health = client.get("/healthz")
    assert health.status_code == 200
    assert health.json() == {"status": "ok"}

    ready = client.get("/readyz")
    assert ready.status_code == 200
    assert ready.json() == {"status": "ready"}

    metrics_resp = client.get("/metrics")
    assert metrics_resp.status_code == 200
    assert "ingestor_webhooks_total" in metrics_resp.text

    monkeypatch.setattr(
        adapter_registry, "check_redis_health", AsyncMock(return_value=False)
    )
    not_ready = client.get("/readyz")
    assert not_ready.status_code == 503
    assert not_ready.json() == {"status": "not_ready"}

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
    assert resp.json()["error"]["code"] == "publish_error"
    assert (
        metrics_registry.get_sample_value(
            "ingestor_webhook_errors_total", {"reason": "publish_error"}
        )
        == 1.0
    )
    assert (
        metrics_registry.get_sample_value(
            "ingestor_webhooks_total", {"outcome": "publish_error"}
        )
        == 1.0
    )


def test_startup_fails_closed_when_token_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("INGESTOR_WEBHOOK_TOKEN", raising=False)
    app_no_ref = create_app(
        _make_settings(token_env_key=None), metrics_registry=CollectorRegistry()
    )
    with pytest.raises(RuntimeError, match="webhook_token"), TestClient(app_no_ref):
        pass

    monkeypatch.setenv("INGESTOR_WEBHOOK_TOKEN", "   ")
    app_blank = create_app(
        _make_settings(token_env_key="INGESTOR_WEBHOOK_TOKEN"),
        metrics_registry=CollectorRegistry(),
    )
    with pytest.raises(RuntimeError, match="empty"), TestClient(app_blank):
        pass


def test_main_invokes_uvicorn(monkeypatch: pytest.MonkeyPatch) -> None:
    run_mock = MagicMock()
    fake_app = object()
    monkeypatch.setattr("ingestor.main.uvicorn.run", run_mock)
    monkeypatch.setattr("ingestor.main.create_app", lambda: fake_app)
    monkeypatch.setenv("INGESTOR_LISTEN_HOST", "127.0.0.1")
    monkeypatch.setenv("INGESTOR_LISTEN_PORT", "9090")

    main()

    run_mock.assert_called_once_with(fake_app, host="127.0.0.1", port=9090)


def test_main_ignores_k8s_service_link_ingestor_port(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run_mock = MagicMock()
    fake_app = object()
    monkeypatch.setattr("ingestor.main.uvicorn.run", run_mock)
    monkeypatch.setattr("ingestor.main.create_app", lambda: fake_app)
    monkeypatch.delenv("INGESTOR_LISTEN_HOST", raising=False)
    monkeypatch.delenv("INGESTOR_LISTEN_PORT", raising=False)
    monkeypatch.setenv("INGESTOR_PORT", "tcp://10.43.110.4:8080")

    main()

    run_mock.assert_called_once_with(fake_app, host="0.0.0.0", port=8080)
