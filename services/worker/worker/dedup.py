from __future__ import annotations

import time
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from redis.asyncio import Redis

DEDUP_KEY_PREFIX = "mesh:workers:dedup:"


def dedup_key(group: str, idempotency_key: str) -> str:
    """Return the canonical Redis key for a consumer-side dedup ledger entry."""
    return f"{DEDUP_KEY_PREFIX}{group}:{idempotency_key}"


@runtime_checkable
class DedupLedger(Protocol):
    """Consumer-side processed-message deduplication ledger."""

    async def is_processed(self, group: str, idempotency_key: str) -> bool: ...

    async def mark_processed(
        self,
        group: str,
        idempotency_key: str,
        *,
        ttl_seconds: float,
    ) -> None: ...

    async def delete(self, group: str, idempotency_key: str) -> None: ...


class RedisDedupLedger:
    """Redis-backed consumer dedup ledger using SET ... PX / EXISTS / DELETE."""

    def __init__(self, redis_client: Redis) -> None:
        self._redis = redis_client

    async def is_processed(self, group: str, idempotency_key: str) -> bool:
        return bool(await self._redis.exists(dedup_key(group, idempotency_key)))

    async def mark_processed(
        self,
        group: str,
        idempotency_key: str,
        *,
        ttl_seconds: float,
    ) -> None:
        px_ms = max(1, int(ttl_seconds * 1000))
        await self._redis.set(
            dedup_key(group, idempotency_key),
            "1",
            px=px_ms,
        )

    async def delete(self, group: str, idempotency_key: str) -> None:
        await self._redis.delete(dedup_key(group, idempotency_key))


class InMemoryDedupLedger:
    """In-memory monotonic-TTL dedup ledger for unit tests and local memory mode."""

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], float] = {}

    async def is_processed(self, group: str, idempotency_key: str) -> bool:
        key = (group, idempotency_key)
        expires_at = self._entries.get(key)
        if expires_at is None:
            return False
        if time.monotonic() >= expires_at:
            self._entries.pop(key, None)
            return False
        return True

    async def mark_processed(
        self,
        group: str,
        idempotency_key: str,
        *,
        ttl_seconds: float,
    ) -> None:
        self._entries[(group, idempotency_key)] = time.monotonic() + ttl_seconds

    async def delete(self, group: str, idempotency_key: str) -> None:
        self._entries.pop((group, idempotency_key), None)
