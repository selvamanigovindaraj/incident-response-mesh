import os

import pytest
from config.settings import AppSettings
from ports.interfaces import AuditSink, BlobStore, LockService, Queue, SecretStore

from adapters.registry import AdapterRegistry

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://irm_user:irm_password@localhost:5432/irm_db"
)


def _settings(**overrides: object) -> AppSettings:
    base: dict[str, object] = {
        "service_name": "test",
        "queue": {"backend": "redis", "redis_url": REDIS_URL},
        "locks": {"backend": "redis", "redis_url": REDIS_URL},
        "blob_store": {"base_dir": "/tmp/test_blobs"},
        "postgres": {"dsn": None},
    }
    base.update(overrides)
    return AppSettings(**base)


@pytest.mark.asyncio
async def test_registry_lifecycle(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TEST_POSTGRES_DSN", POSTGRES_DSN)
    settings = _settings(postgres={"dsn": "TEST_POSTGRES_DSN"})

    async with AdapterRegistry(settings) as registry:
        # Check that we can get each adapter type
        queue = registry.get_queue("test_queue")
        assert isinstance(queue, Queue)

        lock = registry.get_lock_service("test_lock")
        assert isinstance(lock, LockService)

        blob = registry.get_blob_store("test_blob")
        assert isinstance(blob, BlobStore)

        audit = registry.get_audit_sink("test_audit")
        assert isinstance(audit, AuditSink)

        secret = registry.get_secret_store("test_secret")
        assert isinstance(secret, SecretStore)

        # Re-fetching with same key returns identical instance (cached per key)
        assert registry.get_queue("test_queue") is queue
        assert registry.get_lock_service("test_lock") is lock
        assert registry.get_blob_store("test_blob") is blob
        assert registry.get_audit_sink("test_audit") is audit
        assert registry.get_secret_store("test_secret") is secret

        # Different keys return independent adapter instances
        assert registry.get_queue("other_queue") is not queue
        assert registry.get_lock_service("other_lock") is not lock
        assert registry.get_blob_store("other_blob") is not blob
        assert registry.get_audit_sink("other_audit") is not audit
        assert registry.get_secret_store("other_secret") is not secret

    # After stop, accessing queue/lock/audit should raise RuntimeError
    with pytest.raises(RuntimeError, match="Redis client not initialized"):
        registry.get_queue("test_queue")
    with pytest.raises(RuntimeError, match="Redis client not initialized"):
        registry.get_lock_service("test_lock")
    with pytest.raises(RuntimeError, match="Postgres pool not initialized"):
        registry.get_audit_sink("test_audit")


@pytest.mark.asyncio
async def test_registry_uninitialized_access_raises() -> None:
    registry = AdapterRegistry(_settings())
    with pytest.raises(RuntimeError, match="Redis client not initialized"):
        registry.get_queue("default")
    with pytest.raises(RuntimeError, match="Redis client not initialized"):
        registry.get_lock_service("default")
    with pytest.raises(RuntimeError, match="Postgres pool not initialized"):
        registry.get_audit_sink("default")

    # BlobStore and SecretStore work even without redis/postgres initialized
    blob = registry.get_blob_store("default")
    assert isinstance(blob, BlobStore)
    secret = registry.get_secret_store("default")
    assert isinstance(secret, SecretStore)


@pytest.mark.asyncio
async def test_registry_memory_backend_needs_no_redis_client() -> None:
    settings = _settings(queue={"backend": "memory"}, locks={"backend": "memory"})
    async with AdapterRegistry(settings) as registry:
        queue = registry.get_queue("mem_queue")
        assert isinstance(queue, Queue)
        lock = registry.get_lock_service("mem_lock")
        assert isinstance(lock, LockService)


@pytest.mark.asyncio
async def test_registry_passes_dedup_window_and_health_check_memory() -> None:
    settings = _settings(
        queue={
            "backend": "memory",
            "dedup_window_seconds": 42.0,
            "max_deliveries": 5,
        },
        locks={"backend": "memory"},
    )
    async with AdapterRegistry(settings) as registry:
        queue = registry.get_queue("mem_dedup")
        assert getattr(queue, "dedup_window", None) == 42.0
        assert getattr(queue, "max_retries", None) == 5
        assert await registry.check_redis_health() is True


@pytest.mark.asyncio
async def test_registry_passes_dedup_window_and_health_check_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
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

        async def _boom() -> bool:
            raise ConnectionError("redis unreachable")

        assert registry._redis_client is not None
        monkeypatch.setattr(registry._redis_client, "ping", _boom)
        assert await registry.check_redis_health() is False

    # After stop, redis client is closed so health check returns False
    assert await registry.check_redis_health() is False


@pytest.mark.asyncio
async def test_registry_wires_visibility_timeout_and_get_redis_client_memory() -> None:
    settings = _settings(
        queue={
            "backend": "memory",
            "visibility_timeout_seconds": 12.5,
        },
        locks={"backend": "memory"},
    )
    async with AdapterRegistry(settings) as registry:
        queue = registry.get_queue("mem_vis")
        assert getattr(queue, "visibility_timeout", None) == 12.5
        with pytest.raises(RuntimeError, match="Redis client not initialized"):
            registry.get_redis_client()


@pytest.mark.asyncio
async def test_registry_wires_visibility_timeout_and_get_redis_client_redis() -> None:
    from redis.asyncio import Redis

    settings = _settings(
        queue={
            "backend": "redis",
            "redis_url": REDIS_URL,
            "visibility_timeout_seconds": 12.5,
        },
        locks={"backend": "redis", "redis_url": REDIS_URL},
    )
    registry = AdapterRegistry(settings)
    with pytest.raises(RuntimeError, match="Redis client not initialized"):
        registry.get_redis_client()

    async with registry:
        client = registry.get_redis_client()
        assert isinstance(client, Redis)
        assert bool(await client.ping()) is True

        queue = registry.get_queue("redis_vis")
        assert getattr(queue, "_visibility_timeout", None) == 12500
        assert getattr(queue, "_autoclaim_count", None) == 1
        assert getattr(queue, "_dlq_suffix", None) == settings.worker.dlq_suffix

    with pytest.raises(RuntimeError, match="Redis client not initialized"):
        registry.get_redis_client()


@pytest.mark.asyncio
async def test_redis_stream_queue_autoclaim_count_passed_to_xautoclaim() -> None:
    import asyncio
    from typing import Any
    from unittest.mock import AsyncMock

    from adapters.redis_queue import RedisStreamQueue

    observed_counts: list[int] = []
    fake_redis: Any = AsyncMock()
    fake_redis.xgroup_create = AsyncMock(return_value=True)

    async def _fake_xautoclaim(**kwargs: Any) -> list[Any]:
        observed_counts.append(int(kwargs["count"]))
        return ["0-0", [], []]

    async def _fake_xreadgroup(**_kwargs: Any) -> list[Any]:
        raise asyncio.CancelledError

    fake_redis.xautoclaim = _fake_xautoclaim
    fake_redis.xreadgroup = _fake_xreadgroup

    default_queue = RedisStreamQueue(fake_redis)
    with pytest.raises(asyncio.CancelledError):
        await anext(default_queue.consume("topic-a", "group-a"))

    custom_queue = RedisStreamQueue(fake_redis, autoclaim_count=3)
    with pytest.raises(asyncio.CancelledError):
        await anext(custom_queue.consume("topic-a", "group-a"))

    assert observed_counts == [1, 3]
