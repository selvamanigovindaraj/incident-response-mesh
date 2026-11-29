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
