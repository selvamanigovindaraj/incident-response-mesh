from __future__ import annotations

import pytest
from pydantic import ValidationError

from config.settings import AppSettings


def test_app_settings_requires_service_name(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    settings = AppSettings(service_name="test-service")
    assert settings.service_name == "test-service"
    assert settings.app_env == "local"


def test_app_settings_missing_service_name_raises() -> None:
    with pytest.raises(ValidationError):
        AppSettings()


def test_app_settings_defaults_use_memory_backends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for var in ("APP_ENV", "QUEUE__BACKEND", "LOCKS__BACKEND", "POSTGRES__DSN"):
        monkeypatch.delenv(var, raising=False)
    settings = AppSettings(service_name="test-service")
    assert settings.queue.backend == "memory"
    assert settings.locks.backend == "memory"
    assert settings.postgres.dsn is None


def test_queue_backend_redis_requires_redis_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.setenv("QUEUE__BACKEND", "redis")
    monkeypatch.delenv("QUEUE__REDIS_URL", raising=False)
    with pytest.raises(ValidationError) as exc_info:
        AppSettings(service_name="test-service")
    assert "queue.redis_url" in str(exc_info.value)


def test_queue_backend_redis_with_url_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QUEUE__BACKEND", "redis")
    monkeypatch.setenv("QUEUE__REDIS_URL", "redis://localhost:6379/0")
    settings = AppSettings(service_name="test-service")
    assert settings.queue.backend == "redis"
    assert settings.queue.redis_url == "redis://localhost:6379/0"


def test_postgres_dsn_parses_as_secret_ref(monkeypatch: pytest.MonkeyPatch) -> None:
    from config.secrets import SecretRef

    monkeypatch.setenv("POSTGRES__DSN", "POSTGRES_DSN")
    settings = AppSettings(service_name="test-service")
    assert isinstance(settings.postgres.dsn, SecretRef)
    assert settings.postgres.dsn.key == "POSTGRES_DSN"


def test_repr_never_leaks_resolved_secret_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("POSTGRES__DSN", "POSTGRES_DSN")
    monkeypatch.setenv("POSTGRES_DSN", "postgresql://user:hunter2@host/db")
    settings = AppSettings(service_name="test-service")
    assert "hunter2" not in repr(settings)
    assert "SecretRef" in repr(settings)


def test_select_env_file_defaults_to_local(monkeypatch: pytest.MonkeyPatch) -> None:
    from config.settings import _select_env_file

    monkeypatch.delenv("APP_ENV", raising=False)
    assert _select_env_file().endswith("config/env/local.env")


def test_select_env_file_respects_app_env(monkeypatch: pytest.MonkeyPatch) -> None:
    from config.settings import _select_env_file

    monkeypatch.setenv("APP_ENV", "ci")
    assert _select_env_file().endswith("config/env/ci.env")


def test_ci_env_overlay_is_applied_when_app_env_is_ci(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("APP_ENV", "ci")
    monkeypatch.delenv("QUEUE__BACKEND", raising=False)
    monkeypatch.delenv("QUEUE__REDIS_URL", raising=False)
    settings = AppSettings(service_name="test-service")
    assert settings.queue.backend == "redis"
    assert settings.queue.redis_url == "redis://localhost:6379/0"


def test_real_env_var_overrides_env_file(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "ci")
    monkeypatch.setenv("QUEUE__BACKEND", "memory")
    settings = AppSettings(service_name="test-service")
    assert settings.queue.backend == "memory"


def test_load_settings_returns_valid_settings() -> None:
    from config.settings import load_settings

    settings = load_settings("my-service")
    assert settings.service_name == "my-service"


def test_load_settings_exits_nonzero_with_field_named(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from config.settings import load_settings

    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.setenv("QUEUE__BACKEND", "redis")
    monkeypatch.delenv("QUEUE__REDIS_URL", raising=False)

    with pytest.raises(SystemExit) as exc_info:
        load_settings("my-service")

    assert exc_info.value.code == 1
    captured = capsys.readouterr()
    assert "queue" in captured.err
    assert "redis_url" in captured.err


def test_queue_dedup_window_default_and_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.delenv("QUEUE__DEDUP_WINDOW_SECONDS", raising=False)
    settings = AppSettings(service_name="test-service")
    assert settings.queue.dedup_window_seconds == 300.0

    monkeypatch.setenv("QUEUE__DEDUP_WINDOW_SECONDS", "0")
    zero_settings = AppSettings(service_name="test-service")
    assert zero_settings.queue.dedup_window_seconds == 0.0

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


def test_runtime_settings_defaults_and_env_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.delenv("RUNTIME__GRAPHS", raising=False)
    monkeypatch.delenv("RUNTIME__DEFAULT_RECURSION_LIMIT", raising=False)
    settings = AppSettings(service_name="runtime-test")
    assert settings.runtime.graphs == {}
    assert settings.runtime.default_recursion_limit == 25

    monkeypatch.setenv(
        "RUNTIME__GRAPHS",
        '{"toy":"runtime.examples.toy_graph:build_toy_graph"}',
    )
    monkeypatch.setenv("RUNTIME__DEFAULT_RECURSION_LIMIT", "40")
    loaded = AppSettings(service_name="runtime-test")
    assert loaded.runtime.graphs == {
        "toy": "runtime.examples.toy_graph:build_toy_graph"
    }
    assert loaded.runtime.default_recursion_limit == 40


@pytest.mark.parametrize("bad_limit", ["0", "-5"])
def test_runtime_recursion_limit_must_be_positive(
    monkeypatch: pytest.MonkeyPatch,
    bad_limit: str,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.setenv("RUNTIME__DEFAULT_RECURSION_LIMIT", bad_limit)
    with pytest.raises(ValidationError):
        AppSettings(service_name="runtime-test")


def test_queue_visibility_timeout_default_and_env_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.delenv("QUEUE__VISIBILITY_TIMEOUT_SECONDS", raising=False)
    settings = AppSettings(service_name="worker-test")
    assert settings.queue.visibility_timeout_seconds == 30.0

    monkeypatch.setenv("QUEUE__VISIBILITY_TIMEOUT_SECONDS", "12.5")
    overridden = AppSettings(service_name="worker-test")
    assert overridden.queue.visibility_timeout_seconds == 12.5


@pytest.mark.parametrize("bad_timeout", ["0", "-1", "-0.5"])
def test_queue_visibility_timeout_must_be_positive(
    monkeypatch: pytest.MonkeyPatch,
    bad_timeout: str,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.setenv("QUEUE__VISIBILITY_TIMEOUT_SECONDS", bad_timeout)
    with pytest.raises(ValidationError):
        AppSettings(service_name="worker-test")


@pytest.mark.parametrize("app_env", ["ci", "cluster"])
def test_env_overlays_set_visibility_timeout(
    monkeypatch: pytest.MonkeyPatch,
    app_env: str,
) -> None:
    monkeypatch.setenv("APP_ENV", app_env)
    monkeypatch.delenv("QUEUE__VISIBILITY_TIMEOUT_SECONDS", raising=False)
    settings = AppSettings(service_name="worker-test")
    assert settings.queue.visibility_timeout_seconds == 30.0


def test_worker_settings_defaults_and_env_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    for var in (
        "WORKER__WORKER_ID",
        "WORKER__TOPIC",
        "WORKER__CONSUMER_GROUP",
        "WORKER__MAX_CONCURRENCY",
        "WORKER__HEARTBEAT_INTERVAL_SECONDS",
        "WORKER__HEARTBEAT_TTL_SECONDS",
        "WORKER__SHUTDOWN_GRACE_SECONDS",
        "WORKER__EVENT_ROUTES",
        "WORKER__PROBE_HOST",
        "WORKER__PROBE_PORT",
    ):
        monkeypatch.delenv(var, raising=False)

    settings = AppSettings(service_name="worker")
    assert settings.worker.worker_id is None
    assert settings.worker.topic == "mesh.alerts.v1"
    assert settings.worker.consumer_group == "mesh-workers"
    assert settings.worker.max_concurrency == 5
    assert settings.worker.heartbeat_interval_seconds == 5.0
    assert settings.worker.heartbeat_ttl_seconds == 15.0
    assert settings.worker.shutdown_grace_seconds == 20.0
    assert settings.worker.event_routes == {"AlertReceived": "toy"}
    assert settings.worker.probe_host == "0.0.0.0"
    assert settings.worker.probe_port == 8081

    monkeypatch.setenv("WORKER__WORKER_ID", "worker-alpha")
    monkeypatch.setenv("WORKER__TOPIC", "mesh.custom.v1")
    monkeypatch.setenv("WORKER__CONSUMER_GROUP", "custom-group")
    monkeypatch.setenv("WORKER__MAX_CONCURRENCY", "8")
    monkeypatch.setenv("WORKER__HEARTBEAT_INTERVAL_SECONDS", "2.5")
    monkeypatch.setenv("WORKER__HEARTBEAT_TTL_SECONDS", "10.0")
    monkeypatch.setenv("WORKER__SHUTDOWN_GRACE_SECONDS", "0")
    monkeypatch.setenv(
        "WORKER__EVENT_ROUTES",
        '{"AlertReceived":"triage","IncidentEscalated":"escalate"}',
    )
    monkeypatch.setenv("WORKER__PROBE_HOST", "127.0.0.1")
    monkeypatch.setenv("WORKER__PROBE_PORT", "9091")

    overridden = AppSettings(service_name="worker")
    assert overridden.worker.worker_id == "worker-alpha"
    assert overridden.worker.topic == "mesh.custom.v1"
    assert overridden.worker.consumer_group == "custom-group"
    assert overridden.worker.max_concurrency == 8
    assert overridden.worker.heartbeat_interval_seconds == 2.5
    assert overridden.worker.heartbeat_ttl_seconds == 10.0
    assert overridden.worker.shutdown_grace_seconds == 0.0
    assert overridden.worker.event_routes == {
        "AlertReceived": "triage",
        "IncidentEscalated": "escalate",
    }
    assert overridden.worker.probe_host == "127.0.0.1"
    assert overridden.worker.probe_port == 9091


@pytest.mark.parametrize(
    ("interval", "ttl"),
    [("5.0", "5.0"), ("10.0", "5.0")],
)
def test_worker_heartbeat_ttl_must_exceed_interval(
    monkeypatch: pytest.MonkeyPatch,
    interval: str,
    ttl: str,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.setenv("WORKER__HEARTBEAT_INTERVAL_SECONDS", interval)
    monkeypatch.setenv("WORKER__HEARTBEAT_TTL_SECONDS", ttl)
    with pytest.raises(ValidationError) as exc_info:
        AppSettings(service_name="worker")
    assert "heartbeat_ttl_seconds" in str(exc_info.value)


@pytest.mark.parametrize(
    ("env_key", "env_val"),
    [
        ("WORKER__MAX_CONCURRENCY", "0"),
        ("WORKER__HEARTBEAT_INTERVAL_SECONDS", "0"),
        ("WORKER__HEARTBEAT_TTL_SECONDS", "0"),
        ("WORKER__SHUTDOWN_GRACE_SECONDS", "-1"),
        ("WORKER__PROBE_PORT", "0"),
        ("WORKER__PROBE_PORT", "65536"),
        ("WORKER__RETRY_MAX_ATTEMPTS", "-1"),
        ("WORKER__UNKNOWN_MAX_RETRIES", "-1"),
        ("WORKER__RETRY_BASE_DELAY_SECONDS", "0"),
        ("WORKER__RETRY_BASE_DELAY_SECONDS", "-1.0"),
        ("WORKER__RETRY_POLL_INTERVAL_SECONDS", "0"),
        ("WORKER__RETRY_POLL_INTERVAL_SECONDS", "-0.1"),
        ("WORKER__DEDUP_LEDGER_TTL_SECONDS", "0"),
        ("WORKER__DEDUP_LEDGER_TTL_SECONDS", "-10.0"),
    ],
)
def test_worker_settings_field_bounds(
    monkeypatch: pytest.MonkeyPatch,
    env_key: str,
    env_val: str,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.setenv(env_key, env_val)
    with pytest.raises(ValidationError):
        AppSettings(service_name="worker")


def test_worker_hardening_settings_defaults_and_env_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    for var in (
        "QUEUE__MAX_DELIVERIES",
        "QUEUE__VISIBILITY_TIMEOUT_SECONDS",
        "WORKER__RETRY_MAX_ATTEMPTS",
        "WORKER__UNKNOWN_MAX_RETRIES",
        "WORKER__RETRY_BASE_DELAY_SECONDS",
        "WORKER__RETRY_POLL_INTERVAL_SECONDS",
        "WORKER__DEDUP_LEDGER_TTL_SECONDS",
        "WORKER__DLQ_SUFFIX",
    ):
        monkeypatch.delenv(var, raising=False)

    settings = AppSettings(service_name="worker")
    assert settings.worker.retry_max_attempts == 3
    assert settings.worker.unknown_max_retries == 1
    assert settings.worker.retry_base_delay_seconds == 2.0
    assert settings.worker.retry_poll_interval_seconds == 0.2
    assert settings.worker.dedup_ledger_ttl_seconds is None
    assert settings.worker.dlq_suffix == ".dlq"

    # W_max = (3 * 30.0) + (2.0 * 1 + 2.0 * 2 + 2.0 * 4) = 90.0 + 14.0 = 104.0
    assert settings.worker.compute_max_redelivery_window_seconds(
        settings.queue
    ) == pytest.approx(104.0)
    assert settings.worker.effective_dedup_ledger_ttl_seconds(
        settings.queue
    ) == pytest.approx(208.0)

    monkeypatch.setenv("WORKER__RETRY_MAX_ATTEMPTS", "0")
    monkeypatch.setenv("WORKER__UNKNOWN_MAX_RETRIES", "0")
    monkeypatch.setenv("WORKER__RETRY_BASE_DELAY_SECONDS", "1.5")
    monkeypatch.setenv("WORKER__RETRY_POLL_INTERVAL_SECONDS", "0.05")
    monkeypatch.setenv("WORKER__DLQ_SUFFIX", ".dead")
    zero_retry = AppSettings(service_name="worker")
    assert zero_retry.worker.retry_max_attempts == 0
    assert zero_retry.worker.unknown_max_retries == 0
    assert zero_retry.worker.retry_base_delay_seconds == 1.5
    assert zero_retry.worker.retry_poll_interval_seconds == 0.05
    assert zero_retry.worker.dlq_suffix == ".dead"
    assert zero_retry.worker.compute_max_redelivery_window_seconds(
        zero_retry.queue
    ) == pytest.approx(90.0)
    assert zero_retry.worker.effective_dedup_ledger_ttl_seconds(
        zero_retry.queue
    ) == pytest.approx(180.0)


@pytest.mark.parametrize("ttl", ["104.0", "103.99", "50.0"])
def test_dedup_ledger_ttl_rejects_at_or_below_max_redelivery_window(
    monkeypatch: pytest.MonkeyPatch,
    ttl: str,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.setenv("WORKER__DEDUP_LEDGER_TTL_SECONDS", ttl)
    with pytest.raises(ValidationError) as exc_info:
        AppSettings(service_name="worker")
    err_msg = str(exc_info.value)
    assert "worker.dedup_ledger_ttl_seconds" in err_msg
    assert "max_redelivery_window_seconds" in err_msg


def test_dedup_ledger_ttl_accepts_strictly_above_max_redelivery_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.setenv("QUEUE__MAX_DELIVERIES", "2")
    monkeypatch.setenv("QUEUE__VISIBILITY_TIMEOUT_SECONDS", "10.0")
    monkeypatch.setenv("WORKER__RETRY_MAX_ATTEMPTS", "2")
    monkeypatch.setenv("WORKER__RETRY_BASE_DELAY_SECONDS", "1.0")
    # W_max = (2 * 10.0) + (1.0 + 2.0) = 23.0
    monkeypatch.setenv("WORKER__DEDUP_LEDGER_TTL_SECONDS", "23.01")

    settings = AppSettings(service_name="worker")
    assert settings.worker.compute_max_redelivery_window_seconds(
        settings.queue
    ) == pytest.approx(23.0)
    assert settings.worker.effective_dedup_ledger_ttl_seconds(
        settings.queue
    ) == pytest.approx(23.01)
